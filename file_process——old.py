import pandas as pd
from sqlalchemy import create_engine
import logging
from datetime import datetime
import os
import json
from typing import Dict, List, Optional
import traceback
# import psycopg2

# 配置日志
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('etl_processor.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class DataProcessor:
    def __init__(self, db_config: Dict, minio_config: Optional[Dict] = None):
        """
        初始化数据处理器
        
        Args:
            db_config: 数据库连接配置
            minio_config: MinIO配置（可选）
        """
        self.db_config = db_config
        self.minio_config = minio_config
        self.engine = self._create_db_engine()
        
        # 参数映射表（根据实际需求调整）
        self.param_mapping = {
            'temp': 'temperature',
            'tmp': 'temperature', 
            'press': 'pressure',
            'volt': 'voltage',
            'curr': 'current',
            'rpm': 'rotation_speed'
        }
    
    def _create_db_engine(self):
        """创建数据库连接引擎"""
        # 检查db_config是否为None或空
        if not self.db_config:
            logger.warning("数据库配置为空，将跳过数据库写入操作")
            return None
            
        try:
            connection_string = (
                f"postgresql://{self.db_config['user']}:{self.db_config['password']}"
                f"@{self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}"
            )
            engine = create_engine(connection_string)
            logger.info("数据库连接引擎创建成功")
            return engine
        except Exception as e:
            logger.error(f"创建数据库连接引擎失败: {e}")
            # 不再抛出异常，而是返回None，让程序能够继续运行
            return None
    
    def _detect_file_format(self, file_path: str) -> str:
        """检测文件格式"""
        if file_path.endswith('.csv'):
            return 'csv'
        elif file_path.endswith(('.xlsx', '.xls')):
            return 'excel'
        else:
            raise ValueError(f"不支持的文件格式: {file_path}")
    
    def _read_file(self, file_path: str) -> pd.DataFrame:
        """读取文件内容"""
        file_format = self._detect_file_format(file_path)
        
        try:
            if file_format == 'csv':
                # CSV文件读取，处理各种分隔符
                df = pd.read_csv(file_path, encoding='utf-8')
                if df.empty:
                    # 尝试其他编码和分隔符
                    df = pd.read_csv(file_path, encoding='gbk', sep=None, engine='python')
            else:
                # Excel文件读取
                df = pd.read_excel(file_path, engine='openpyxl')
            
            logger.info(f"成功读取文件: {file_path}, 数据形状: {df.shape}")
            return df
        
        except Exception as e:
            logger.error(f"读取文件失败 {file_path}: {e}")
            raise
    
    def _extract_device_id(self, file_path: str) -> int:
        """从文件路径中提取设备ID"""
        try:
            # 假设文件命名格式: device_{id}_params.csv
            filename = os.path.basename(file_path)
            if 'device_' in filename:
                device_part = filename.split('_')[1]
                device_id = int(''.join(filter(str.isdigit, device_part)))
                return device_id
            else:
                # 如果无法从文件名提取，使用默认值或查询元数据
                logger.warning(f"无法从文件名提取设备ID: {filename}")
                return 0  # 默认设备ID
        except Exception as e:
            logger.error(f"提取设备ID失败: {e}")
            return 0
    
    def _standardize_column_names(self, df: pd.DataFrame) -> pd.DataFrame:
        """标准化列名"""
        df_clean = df.copy()
        
        # 移除空格和特殊字符
        df_clean.columns = [col.strip().lower().replace(' ', '_') for col in df_clean.columns]
        
        # 参数名映射
        df_clean.columns = [self.param_mapping.get(col, col) for col in df_clean.columns]
        
        return df_clean
    
    def _parse_timestamp(self, df: pd.DataFrame) -> pd.DataFrame:
        """解析时间戳列"""
        df_clean = df.copy()
        
        # 常见的时间戳列名
        time_columns = ['timestamp', 'time', 'datetime', 'date_time']
        
        for time_col in time_columns:
            if time_col in df_clean.columns:
                try:
                    df_clean[time_col] = pd.to_datetime(df_clean[time_col], utc=True)
                    logger.info(f"成功解析时间戳列: {time_col}")
                    break
                except Exception as e:
                    logger.warning(f"解析时间戳列 {time_col} 失败: {e}")
        
        # 如果没有时间戳列，添加处理时间
        if not any(col in df_clean.columns for col in time_columns):
            df_clean['timestamp'] = pd.Timestamp.now(tz='UTC')
            logger.info("添加当前时间作为时间戳")
        
        return df_clean
    
    def _reshape_to_long_format(self, df: pd.DataFrame, device_id: int) -> pd.DataFrame:
        """
        将宽表转换为长表格式
        原始数据可能是：
            timestamp | temperature | pressure | voltage
        转换为：
            timestamp | device_id | param_name | value
        """
        # 识别时间戳列和参数列
        time_columns = ['timestamp', 'time', 'datetime']
        param_columns = [col for col in df.columns if col not in time_columns]
        
        # 找到时间戳列
        time_col = next((col for col in time_columns if col in df.columns), None)
        
        if not time_col:
            logger.error("未找到时间戳列")
            return pd.DataFrame()
        
        # 重塑数据
        long_data = []
        for _, row in df.iterrows():
            timestamp = row[time_col]
            for param in param_columns:
                if pd.notna(row[param]):
                    long_data.append({
                        'time': timestamp,
                        'device_id': device_id,
                        'param_name': param,
                        'value': float(row[param]),
                        'created_at': pd.Timestamp.now(tz='UTC')
                    })
        
        result_df = pd.DataFrame(long_data)
        logger.info(f"数据重塑完成，生成 {len(result_df)} 条记录")
        return result_df
    
    def _validate_data(self, df: pd.DataFrame) -> bool:
        """数据验证"""
        if df.empty:
            logger.warning("数据框为空")
            return False
        
        required_columns = ['time', 'device_id', 'param_name', 'value']
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            logger.error(f"缺少必要列: {missing_columns}")
            return False
        
        # 检查数据质量
        if df['value'].isna().any():
            logger.warning("存在空值，将进行清理")
            df.dropna(subset=['value'], inplace=True)
        
        # 检查异常值（可根据实际需求调整）
        value_stats = df['value'].describe()
        logger.info(f"数值统计: {value_stats.to_dict()}")
        
        return True
    
    def _save_to_database(self, df: pd.DataFrame, original_file_path: str) -> bool:
        """保存数据到数据库"""
        # 检查数据库引擎是否可用
        if not self.engine:
            logger.warning("数据库引擎不可用，跳过数据库写入操作")
            return False
            
        try:
            # 添加文件路径信息
            df['file_path'] = original_file_path
            
            # 写入数据库
            with self.engine.connect() as conn:
                df.to_sql(
                    'device_params', 
                    conn, 
                    if_exists='append', 
                    index=False,
                    method='multi',
                    chunksize=1000
                )
            
            logger.info(f"成功写入 {len(df)} 条记录到数据库")
            return True
            
        except Exception as e:
            logger.error(f"写入数据库失败: {e}")
            return False
    
    def _archive_file(self, file_path: str):
        """归档已处理的文件"""
        try:
            if self.minio_config:
                # 上传到 MinIO
                self._upload_to_minio(file_path)
            else:
                # 本地归档
                archive_dir = "processed_archive"
                os.makedirs(archive_dir, exist_ok=True)
                
                filename = os.path.basename(file_path)
                archive_path = os.path.join(
                    archive_dir, 
                    f"{filename}.{datetime.now().strftime('%Y%m%d_%H%M%S')}"
                )
                os.rename(file_path, archive_path)
                logger.info(f"文件已归档: {archive_path}")
                
        except Exception as e:
            logger.warning(f"文件归档失败: {e}")
    
    def _upload_to_minio(self, file_path: str):
        """上传文件到 MinIO（可选功能）"""
        # MinIO 上传实现
        pass

    def process_file(self, file_path: str, device_id: Optional[int] = None) -> bool:
        """
        处理单个文件的主函数
        
        Args:
            file_path: 文件路径
            device_id: 设备ID（如果为None则从文件名提取）
        
        Returns:
            bool: 处理是否成功
        """
        logger.info(f"开始处理文件: {file_path}")
        
        try:
            # 1. 读取文件
            raw_df = self._read_file(file_path)
            
            # 2. 提取设备ID
            if device_id is None:
                device_id = self._extract_device_id(file_path)
            
            # 3. 标准化列名
            standardized_df = self._standardize_column_names(raw_df)
            
            # 4. 解析时间戳
            time_df = self._parse_timestamp(standardized_df)
            
            # 5. 重塑为长格式
            long_df = self._reshape_to_long_format(time_df, device_id)
            
            # 6. 数据验证
            if not self._validate_data(long_df):
                logger.error("数据验证失败")
                return False
            
            # 7. 写入数据库
            success = self._save_to_database(long_df, file_path)
            
            if success:
                logger.info(f"文件处理完成: {file_path}")
                # 8. 归档文件（可选）
                self._archive_file(file_path)
            else:
                logger.error(f"文件处理失败: {file_path}")
            
            return success
            
        except Exception as e:
            logger.error(f"处理文件时发生错误 {file_path}: {e}")
            logger.error(traceback.format_exc())
            return False
    
    def process_file2(self, file_path: str, config: Dict) -> bool:
        """
        处理单个文件的主函数（支持完整配置）
        Args:
            file_path: 文件路径
            config: 完整的配置对象，包含设备信息、数据库信息等
        Returns:
            bool: 处理是否成功
        """
        logger.info(f"开始处理文件: {file_path}, 使用配置: {json.dumps(config, ensure_ascii=False)[:100]}...")
        
        try:
            # 1. 读取文件
            raw_df = self._read_file(file_path)
            
            # 3. 标准化列名
            standardized_df = self._standardize_column_names(raw_df)
            
            # 4. 解析时间戳
            time_df = self._parse_timestamp(standardized_df)
            
            # 5. 重塑为长格式
            long_df = self._reshape_to_long_format(time_df, device_id)
            
            # 6. 数据验证
            if not self._validate_data(long_df):
                logger.error("数据验证失败")
                return False
            
            # 7. 写入数据库
            success = self._save_to_database(long_df, file_path)
            
            if success:
                logger.info(f"文件处理完成: {file_path}")
                
                # 8. 根据配置进行归档（如果配置中指定了归档）
                if config and isinstance(config, dict) and config.get('archive', False):
                    # 这里可以根据配置实现更灵活的归档逻辑
                    # 例如，使用配置中指定的归档路径
                    self._archive_file(file_path)
            else:
                logger.error(f"文件处理失败: {file_path}")
            
            return success
            
        except Exception as e:
            logger.error(f"处理文件时发生错误 {file_path}: {e}")
            logger.error(traceback.format_exc())
            return False

# data_processor = DataProcessor(db_config)
# 使用示例
# if __name__ == "__main__":
#     # 数据库配置
#     db_config = {
#         'host': 'localhost',
#         'port': 5432,
#         'database': 'tsdb',
#         'user': 'postgres',
#         'password': 'password'
#     }
    
#     # 创建处理器实例
#     processor = DataProcessor(db_config)
    
#     # 处理单个文件
#     result = processor.process_file("device_001_params.csv")
    
#     # 批量处理文件
#     import glob
#     csv_files = glob.glob("data/*.csv") + glob.glob("data/*.xlsx")
    
#     for file_path in csv_files:
#         success = processor.process_file(file_path)
#         if success:
#             print(f"✓ {file_path} 处理成功")
#         else:
#             print(f"✗ {file_path} 处理失败")