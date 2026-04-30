# 文件监听服务 (使用watchdog库实现文件系统监控)
# 功能：监控指定目录下的JSON文件创建事件，并将文件路径发送到Kafka消息队列
import watchdog.events
from watchdog.observers import Observer
import kafka
import config
import os
import file_process
import requests
import json
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from watchdog.utils.dirsnapshot import DirectorySnapshot, DirectorySnapshotDiff


def getConfigFromServer():
    with open('config_example.json', 'r', encoding='utf-8') as file:  
    # 使用json.load()方法解析JSON数据  
        data = json.load(file)
        return data
    # 从服务器获取配置
    # 这里简单模拟一个GET请求，实际情况中需要使用HTTP库发送请求
    try:
        response = requests.get(f"{localConfig._config['app']['server_url']}/config/{localConfig._config['app']['id']}")
        if response.status_code == 200:
            return response.json()
        else:
            raise Exception(f"获取配置失败，状态码：{response.status_code}")
    except Exception as e:
        raise Exception(f"获取配置失败，异常：{e}")

config = getConfigFromServer()

# 用于处理特定模式的文件系统事件
class KafkaHandler(watchdog.events.PatternMatchingEventHandler):
    def __init__(self, patterns, ignore_directories, config):
        super().__init__(patterns=patterns, ignore_directories=ignore_directories)
        self.config = config
        # 创建线程池，最大线程数可根据配置调整
        self.executor = ThreadPoolExecutor(max_workers=config.get('max_workers', 10))
    
    # 异步处理Kafka消息发送
    def process_file_async(self, file_path):
        try:
            # 创建Kafka生产者实例，连接到指定的Kafka服务器
            # bootstrap_servers参数指定Kafka集群地址和端口
            producer = kafka.KafkaProducer(bootstrap_servers=self.config.get('kafka_config', {}).get('bootstrap_servers'))
            # 发送文件路径到名为'raw-files'的Kafka主题
            # 需要将字符串编码为UTF-8字节流
            producer.send(self.config.get('kafka_config', {}).get('topics', ['raw-files'])[0], file_path.encode('utf-8'))
            # 刷新Kafka生产者，确保消息被发送
            producer.flush()
            print(f'Kafka发送完成：{file_path}')
        except Exception as e:
            print(f'Kafka发送失败：{file_path}，错误：{e}')
    
    # 重写on_created方法，处理文件创建事件
    def on_created(self, event):
        # event.src_path获取创建的文件路径
        file_path = event.src_path
        print(f'检测到新文件：{file_path}')
        # 使用线程池异步处理文件
        self.executor.submit(self.process_file_async, file_path)

# 自定义事件处理器类，继承自PatternMatchingEventHandler
# 用于处理特定模式的文件系统事件
class LocalHandler(watchdog.events.PatternMatchingEventHandler):
    def __init__(self, patterns, ignore_directories, config):
        super().__init__(patterns=patterns, ignore_directories=ignore_directories)
        self.config = config
        self.monitor_path = config.get('monitor_path')
        self.process_exsit_files = config.get('process_exsit_files', False)
        # 创建线程池，最大线程数可根据配置调整
        self.executor = ThreadPoolExecutor(max_workers=config.get('max_workers', 3))
        # 初始化数据处理器
        self.file_processor = file_process.FileProcessor(self.config)
        # self.data_processor = file_process.DataProcessor(self.config.get('database_config'))
        # qself.data_processor = file_process.DataProcessor()

        # 初始化目录快照
        self.delay = config.get('delay', 0)
        if(self.delay> 0):
            self.delay = config.get('delay', 5)
            self.initial_snapshot = DirectorySnapshot(self.monitor_path)
            self.delay_timer = None
    
    # 异步处理本地文件
    def process_file_async(self, file_path):
        try:
            print(f'开始本地处理文件：{file_path},线程id：{threading.get_ident()}')
            # debugger
            time.sleep(10)
            # 使用实例调用process_file2方法，传递配置参数
            # success = self.data_processor.process_file2(file_path, self.config)
            success = self.file_processor.process_file(file_path)
            # time.sleep(20)
            if success:
                print(f'本地处理完成：{file_path}')
            else:
                print(f'本地处理失败：{file_path}')
        except Exception as e:
            print(f'本地处理失败：{file_path}，错误：{e}')
    
    def on_created(self, event):
        if self.delay > 0:
            # 通过定时器减少不必要的检查
            # 如果定时器已存在，取消它
            if self.delay_timer:
                self.delay_timer.cancel()
            # 创建一个新的定时器，延迟后执行检查快照的操作
            # 通过快照检测文件系统变化
            self.delay_timer = threading.Timer(self.delay, self._check_directory_changes)
            self.delay_timer.start()
            print(f'延迟检查目录变化，延迟时间：{self.delay}秒')
        else:
            self.file_change_event(event.src_path)

    def _check_directory_changes(self):
        # 获取当前目录的新快照
        new_snapshot = DirectorySnapshot(self.monitor_path)
        snapshot_difference = DirectorySnapshotDiff(self.initial_snapshot, new_snapshot)
        # 更新初始快照为新快照
        self.initial_snapshot = new_snapshot
        # 清空定时器
        self.delay_timer = None
        # 打印目录变化信息
        self._print_changes(snapshot_difference)
        diff_files = snapshot_difference.files_created
        for file_path in diff_files:
            # 使用线程池异步处理文件
            self.file_change_event(file_path)
        # 计算新旧快照之间的差异
        # snapshot_difference = DirectorySnapshotDiff(self.initial_snapshot, new_snapshot)
        # 打印目录变化信息
        # self._print_changes(snapshot_difference)

    # 重写on_created方法，处理文件创建事件
    # def on_created(self, event):
    #     # event.src_path获取创建的文件路径
    #     file_path = event.src_path
    #     print(f'检测到新文件：{file_path}')
    #     # 使用线程池异步处理文件
    #     self.executor.submit(self.process_file_async, file_path)

    def file_change_event(self,file_path):
        # 使用线程池异步处理文件
        self.executor.submit(self.process_file_async, file_path)
    
    def _print_changes(self, diff):
        # 打印文件和目录的创建、删除、修改和移动信息
        print("创建的文件:", diff.files_created)
        print("删除的文件:", diff.files_deleted)
        print("修改的文件:", diff.files_modified)
        print("移动的文件:", diff.files_moved)
        print("修改的目录:", diff.dirs_modified)
        print("移动的目录:", diff.dirs_moved)
        print("删除的目录:", diff.dirs_deleted)
        print("创建的目录:", diff.dirs_created)

# 启动文件监听服务
def Start():
    # 创建事件处理器实例
    # patterns=['*.json']：只监控JSON格式的文件
    # ignore_directories=True：忽略目录创建事件，只处理文件事件
    # 创建观察者实例
    observer = Observer()
    # 保存所有事件处理器实例，用于后续关闭线程池
    event_handlers = []
    # dirs = config.monitor_paths
    for item in config:
        # 检查监听路径是否存在，如果不存在则创建它
        monitor_path = item['monitor_path']
        if not os.path.exists(monitor_path):
            try:
                os.makedirs(monitor_path)
                print(f'已创建监听路径：{monitor_path}')
            except Exception as e:
                print(f'创建监听路径失败：{monitor_path}，错误：{e}')
                continue
        print(f'已监听路径：{monitor_path}')
        if item['processing_mode'] == 'local':
            event_handler = LocalHandler(patterns=['*.*'], ignore_directories=True, config=item)
        else:
            event_handler = KafkaHandler(patterns=['*.*'], ignore_directories=True, config=item)
        # 保存事件处理器实例
        event_handlers.append(event_handler)
        # 配置观察者：绑定事件处理器，设置监听路径为当前目录('.')，recursive=True表示递归监听子目录
        observer.schedule(event_handler, path=item['monitor_path'], recursive=item['reserve_file'])
    # 启动观察者线程，开始监听文件系统事件
    observer.start()
    
    try:
        print('start!')
        # 主程序进入无限循环，保持监听状态
        while True:
            time.sleep(10) # 监控频率（1s1次，根据自己的需求进行监控）
            pass
    except KeyboardInterrupt:
        print('KeyboardInterrupt!')
    finally:
        # 捕获键盘中断信号(Ctrl+C)，停止观察者
        observer.stop()
        # 关闭所有线程池
        for handler in event_handlers:
            print(f'等待线程池关闭...')
            handler.executor.shutdown(wait=True)  # 等待所有线程完成
            print(f'线程池已关闭：{handler.config["monitor_path"]}')
        # 确保资源正确释放
        observer.join()
        print('stopped!')

def StopObserver(observer: Observer, event_handlers: list):
    observer.stop()
    for handler in event_handlers:
        print(f'等待线程池关闭...')
        handler.executor.shutdown(wait=True)  # 等待所有线程完成
        print(f'线程池已关闭：{handler.config["monitor_path"]}')
    observer.join()
    print('stopped!')

# 部署说明：每台设备所在服务器运行此监听程序
if __name__ == '__main__':
    Start()