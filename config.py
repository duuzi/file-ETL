import yaml
import os
from typing import Dict, Any, List
from dataclasses import dataclass

@dataclass
class KafkaConfig:
    bootstrap_servers: List[str]
    topics: Dict[str, str]
    consumer_group: str
    auto_offset_reset: str
    enable_auto_commit: bool
    session_timeout_ms: int
    max_poll_records: int

@dataclass
class LocalProcessingConfig:
    input_directories: List[str]
    file_patterns: List[str]
    scan_interval: int
    move_processed: bool
    processed_dir: str
    error_dir: str

@dataclass
class DatabaseConfig:
    host: str
    port: int
    database: str
    username: str
    password: str
    schema: str
    ssl_mode: str
    pool_size: int
    max_overflow: int

class Config:
    def __init__(self, config_path: str = "config.yaml"):
        self.config_path = config_path
        self._config = self._load_config()
        self._resolve_env_variables()
    
    def _load_config(self) -> Dict[str, Any]:
        """加载YAML配置文件"""
        with open(self.config_path, 'r', encoding='utf-8') as f:
            config = yaml.safe_load(f)
        return config
    
    def _resolve_env_variables(self):
        """解析环境变量"""
        def resolve_dict(obj):
            if isinstance(obj, dict):
                return {k: resolve_dict(v) for k, v in obj.items()}
            elif isinstance(obj, list):
                return [resolve_dict(item) for item in obj]
            elif isinstance(obj, str) and obj.startswith('${') and obj.endswith('}'):
                env_var = obj[2:-1]
                return os.getenv(env_var, '')
            else:
                return obj
        
        self._config = resolve_dict(self._config)
    
    @property
    def processing_mode(self) -> str:
        return self._config['processing']['mode']
    
    @property
    def kafka_config(self) -> KafkaConfig:
        kafka_cfg = self._config['processing']['kafka']
        return KafkaConfig(
            bootstrap_servers=kafka_cfg['bootstrap_servers'],
            topics=kafka_cfg['topics'],
            consumer_group=kafka_cfg['consumer_group'],
            auto_offset_reset=kafka_cfg['auto_offset_reset'],
            enable_auto_commit=kafka_cfg['enable_auto_commit'],
            session_timeout_ms=kafka_cfg['session_timeout_ms'],
            max_poll_records=kafka_cfg['max_poll_records']
        )
    
    @property
    def local_config(self) -> LocalProcessingConfig:
        local_cfg = self._config['processing']['local']
        return LocalProcessingConfig(
            input_directories=local_cfg['input_directories'],
            file_patterns=local_cfg['file_patterns'],
            scan_interval=local_cfg['scan_interval'],
            move_processed=local_cfg['move_processed'],
            processed_dir=local_cfg['processed_dir'],
            error_dir=local_cfg['error_dir']
        )
    
    @property
    def database_config(self) -> DatabaseConfig:
        db_cfg = self._config['database']['timescaledb']
        return DatabaseConfig(
            host=db_cfg['host'],
            port=db_cfg['port'],
            database=db_cfg['database'],
            username=db_cfg['username'],
            password=db_cfg['password'],
            schema=db_cfg.get('schema', 'public'),
            ssl_mode=db_cfg.get('ssl_mode', 'prefer'),
            pool_size=db_cfg.get('pool_size', 10),
            max_overflow=db_cfg.get('max_overflow', 20)
        )
    
    def get_param_mapping(self) -> Dict[str, List[str]]:
        return self._config['param_mappings']
    
    def get_validation_rules(self) -> Dict[str, Any]:
        return self._config['validation']