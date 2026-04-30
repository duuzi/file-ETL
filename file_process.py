import logging
from typing import Dict
import traceback
from data_process import DataProcessor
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

class FileProcessor: 
    def __init__(self, config: Dict):
        self.config = config
        # 读取config中的handler_mode，此处用于拓展后续的功能
        self.handler_mode = self.config.get('handler_mode')
        # self.db_processors = []
        self.analyze_file = self.config.get('analyze_file')
        db_configs = self.config.get('db_infos')
        self.data_processor = DataProcessor(db_configs)
        self.archive = self.config.get('archive')
        self.archive_path = self.config.get('archive_path')
        self.archive_error_path = self.config.get('archive_error_path')
    
    def process_file(self, file_path: str)->bool:
        """处理文件"""
        result = False
        try:
            # 仅记录日志
            logger.info(f"记录日志：{file_path}")
            result = True
            if self.analyze_file:
                logger.info(f"转换数据并归档：{file_path}")
                result, msg = self.data_processor.process_file2(file_path, self.config)
            if self.archive:
                if result:
                    self.data_processor._archive_file(file_path,self.archive_path)
                else:
                    self.data_processor._archive_file(file_path,self.archive_error_path)
        except Exception as e:
            logger.error(f"处理文件 {file_path} 失败: {e}")
            traceback.print_exc()
            result = False
        return result

