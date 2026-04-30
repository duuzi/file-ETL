import pandas as pd
from sqlalchemy import create_engine
import logging
from datetime import datetime
import os
import json
from typing import Dict, List, Optional
import traceback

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
    def __init__(self, db_configs: Dict, minio_config: Optional[Dict] = None):
        """
        初始化数据处理器
        Args:
            db_config: 数据库连接配置
            minio_config: MinIO配置（可选）
        """
        self.db_configs = db_configs
        self.minio_config = minio_config
        self.db_engines = []
        if db_configs:
            for db_config in db_configs:
                engine = self._create_db_engine(db_config)
                if engine:
                    self.db_engines.append({'name': db_config['name'],'engine': engine})
    
    def _create_db_engine(self, db_config: Dict):
        """创建数据库连接引擎"""
        # 检查db_config是否为None或空
        if not db_config:
            logger.warning("数据库配置为空，将跳过数据库写入操作")
            return None
            
        try:
            """
            示例:postgresql+pg8000://dbuser:kx%40jj5%2Fg@pghost10/appdb
            Dialect 名称包括 SQLAlchemy dialect 的标识名称，
            例如 sqlite、mysql、postgresql、oracle 或 mssql。drivername 是 DBAPI 的名称，
            用于使用全小写字母连接到数据库。
            如果未指定，则将导入 “默认” DBAPI（如果可用） - 此默认通常是该后端最广为人知的驱动程序。
            """
            connection_string = db_config['connection_string']
            # connection_string = (
            #     f"postgresql://{self.db_config['user']}:{self.db_config['password']}"
            #     f"@{self.db_config['host']}:{self.db_config['port']}/{self.db_config['database']}"
            # )
            engine = create_engine(connection_string)
            logger.info(f"数据库连接引擎创建成功dbName={db_config['name']}")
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
    
    def _read_file(self, file_path: str, sheet_index: Optional[int] = None, sheet_name: Optional[str] = None) -> pd.DataFrame:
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
                # Excel文件读取，支持指定工作表
                if sheet_name is not None:
                    df = pd.read_excel(file_path, sheet_name=sheet_name, engine='openpyxl')
                elif sheet_index is not None:
                    df = pd.read_excel(file_path, sheet_name=sheet_index, engine='openpyxl')
                else:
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
        # df_clean = df.copy()
        
        # 移除空格和特殊字符
        # df_clean.columns = [col.strip().lower().replace(' ', '_') for col in df_clean.columns]
        
        # 参数名映射
        # df_clean.columns = [self.param_mapping.get(col, col) for col in df_clean.columns]
        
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
    
    def _save_to_database(self, db_name: str, db_table_name: str, df_to_save: pd.DataFrame, original_file_path: str) -> bool:
        """保存数据到数据库"""
        # 检查数据库引擎是否可用
        db_engine = next((x for x in self.db_engines if x['name'] == db_name), None)
        
        if not db_engine:
            logger.warning("数据库引擎不可用，跳过数据库写入操作")
            return False
            
        try:
            # 复制DataFrame以避免修改原始数据
            #df_to_save = df.copy()
            
            # 添加文件路径信息
            # df_to_save['file_path'] = original_file_path
            
            # 获取表名
            # table_name = df_to_save.get('table_name').iloc[0] if 'table_name' in df_to_save.columns and len(df_to_save) > 0 else 'device_params'
            logger.info(f"将数据写入表: {db_table_name}")
            
            # 移除不需要写入数据库的列
            # columns_to_remove = ['table_name', 'db_name']
            # for col in columns_to_remove:
            #     if col in df_to_save.columns:
            #         df_to_save = df_to_save.drop(columns=[col])
            
            # 写入数据库
            with db_engine['engine'].connect() as conn:
                df_to_save.to_sql(
                    db_table_name, 
                    conn, 
                    if_exists='append', 
                    index=False,
                    method='multi',
                    chunksize=1000
                )
            
            logger.info(f"成功写入 {len(df_to_save)} 条记录到表 {db_table_name}")
            return True
            
        except Exception as e:
            logger.error(f"写入数据库失败: {e}")
            return False
    
    def _archive_file(self, file_path: str,archive_dir: str):
        """归档已处理的文件"""
        try:
            if self.minio_config:
                # 上传到 MinIO
                self._upload_to_minio(file_path)
            else:
                # 本地归档
                if archive_dir is None or archive_dir == "":
                    logger.warning("归档目录为空")
                    return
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
            # standardized_df = self._standardize_column_names(raw_df)
            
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
    
    def process_file2(self, file_path: str, config: Dict) -> (bool,str):
        """
        处理单个文件的主函数（支持完整配置和parse_config解析）
        Args:
            file_path: 文件路径
            config: 完整的配置对象，包含设备信息、数据库信息、parse_config等
        Returns:
            bool: 处理是否成功
        """
        logger.info(f"开始处理文件: {file_path}, 使用配置: {json.dumps(config, ensure_ascii=False)[:100]}...")
        
        try:
            # 获取解析配置
            parse_configs = config.get('parse_config', [])
            if not parse_configs:
                logger.error("未找到parse_config配置")
                return False,"未找到parse_config配置"
            
            # 1. 将parse_config按(sheetIndex, sheetName, dbTableName, dbName)分组
            config_groups = {}
            for parse_config in parse_configs:
                sheet_index = parse_config.get('sheetIndex')
                sheet_name = parse_config.get('sheetName')
                db_table_name = parse_config.get('dbTableName')
                db_name = parse_config.get('dbName')
                
                # 验证必要的配置项
                if not db_table_name or not db_name or not sheet_name:
                    logger.error(f"解析配置缺少必要字段: {parse_config}")
                    continue

                # 构建分组键
                group_key = (sheet_name, db_table_name, db_name)
                if group_key not in config_groups:
                    config_groups[group_key] = []
                config_groups[group_key].append(parse_config)
            
            # 2. 处理每个分组
            for group_key, group_configs in config_groups.items():
                sheet_name, db_table_name, db_name = group_key
                logger.info(f"处理分组: sheetName={sheet_name}, dbTableName={db_table_name}, dbName={db_name}")
                
                # 读取对应的sheet数据
                try:
                    raw_df = self._read_file(file_path, sheet_name=sheet_name)
                    logger.info(f"成功读取工作表:Name={sheet_name}, 行数={len(raw_df)}")
                except Exception as e:
                    logger.error(f"读取工作表失败:Name={sheet_name}, 错误: {e}")
                    continue
                
                # 3. 构建完整的DataFrame
                # 首先创建一个与raw_df行数相同的空DataFrame
                df_to_write = pd.DataFrame(index=range(len(raw_df)))
                
                # 应用该分组下的所有配置
                for parse_config in group_configs:
                    field_name = parse_config.get('fieldName')
                    if not field_name:
                        logger.error(f"解析配置缺少字段名: {parse_config}")
                        continue
                    
                    # 获取源数据列
                    excel_column_name = parse_config.get('excelColumnName')
                    excel_column_index = parse_config.get('excelColumnIndex')
                    value = parse_config.get('value')
                    
                    # 如果value不为空，则直接使用该值
                    if value is not None and value != "":
                        logger.info(f"使用配置的固定值: {field_name}={value}")
                        # 将固定值应用到所有行
                        df_to_write[field_name] = value
                    else:
                        # 从文件中读取数据
                        try:
                            if excel_column_name:
                                # 使用列名读取
                                if excel_column_name not in raw_df.columns:
                                    logger.error(f"文件中未找到列: {excel_column_name}")
                                    continue
                                df_to_write[field_name] = raw_df[excel_column_name]
                            elif excel_column_index:
                                # 使用列索引读取（注意：excelColumnIndex从1开始，而pandas从0开始）
                                column_index = excel_column_index - 1
                                if column_index < 0 or column_index >= len(raw_df.columns):
                                    logger.error(f"列索引超出范围: {excel_column_index}")
                                    continue
                                df_to_write[field_name] = raw_df.iloc[:, column_index]
                            else:
                                logger.error(f"解析配置缺少列指定: {parse_config}")
                                continue
                        except Exception as e:
                            logger.error(f"获取列数据失败: {parse_config}, 错误: {e}")
                            continue
                
                # 4. 添加元数据
                # 检查是否需要添加基础字段
                if config.get('save_basic_fields', False):
                    df_to_write['original_file_path'] = file_path
                    df_to_write['processed_at'] = datetime.now()
                # df_to_write['db_name'] = db_name
                # df_to_write['table_name'] = db_table_name
                
                # 5. 写入数据库
                logger.info(f"准备写入数据库: dbName={db_name}, tableName={db_table_name}, 行数={len(df_to_write)}")
                success = self._save_to_database(db_name, db_table_name, df_to_write, file_path)
                
                if not success:
                    logger.error(f"写入数据库失败: {db_table_name}")
                    continue
            
            logger.info(f"文件处理完成: {file_path}")
            
            # 根据配置进行归档（如果配置中指定了归档）
            # if config and isinstance(config, dict) and config.get('archive', False):
            #     # 这里可以根据配置实现更灵活的归档逻辑
            #     # 例如，使用配置中指定的归档路径
            #     archive_path = config.get('archive_path')
            #     if archive_path:
            #         # 如果指定了归档路径，则使用该路径
            #         # 这里需要实现根据指定路径归档的逻辑
            #         logger.info(f"使用指定归档路径: {archive_path}")
            #         # 目前仍使用默认的归档逻辑
            #         self._archive_file(file_path)
            #     else:
            #         self._archive_file(file_path)
            
            return True,f"{file_path}文件处理成功"
            
        except Exception as e:
            logger.error(f"处理文件时发生错误 {file_path}: {e}")
            logger.error(traceback.format_exc())
            return False,f"{file_path}文件处理失败：{e}"
