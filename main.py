import threading
import time
import signal
import sys
from file_observer import FileObserver
from config_receiver import ConfigReceiver
import requests
import json

class ApplicationManager:
    """应用程序管理器 - 协调文件监听和配置接收服务"""
    
    def __init__(self):
        self.config = self._load_initial_config()
        self.file_observer = None
        self.config_receiver = None
        self.running = False
        self.threads = []
        
        # 注册信号处理器
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _load_initial_config(self):
        """加载初始配置"""
        try:
            with open('config_example.json', 'r', encoding='utf-8') as file:
                return json.load(file)
        except Exception as e:
            print(f"加载初始配置失败: {e}")
            return []
    
    def _signal_handler(self, signum, frame):
        """信号处理器 - 优雅关闭"""
        print(f"\n收到信号 {signum}，正在关闭服务...")
        self.stop()
        sys.exit(0)
    
    def start(self):
        """启动所有服务"""
        if self.running:
            print("服务已经在运行中")
            return
        
        print("=" * 60)
        print("启动文件ETL系统")
        print("=" * 60)
        
        self.running = True
        
        # 启动文件监听服务
        self._start_file_observer()
        
        # 启动配置接收服务
        self._start_config_receiver()
        
        print("所有服务已启动")
        print("按 Ctrl+C 停止服务")
        
        # 主线程等待
        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n收到键盘中断信号")
        finally:
            self.stop()
    
    def _start_file_observer(self):
        """启动文件监听服务（在独立线程中）"""
        def run_observer():
            try:
                print("启动文件监听服务...")
                self.file_observer = FileObserver(self.config)
                self.file_observer.StartObserver()
            except Exception as e:
                print(f"文件监听服务异常: {e}")
        
        observer_thread = threading.Thread(target=run_observer, name="FileObserver")
        observer_thread.daemon = True
        observer_thread.start()
        self.threads.append(observer_thread)
        print("文件监听服务线程已启动")
    
    def _start_config_receiver(self):
        """启动配置接收服务（在独立线程中）"""
        def run_receiver():
            try:
                print("启动配置接收服务...")
                self.config_receiver = ConfigReceiver()
                self.config_receiver.start()
            except Exception as e:
                print(f"配置接收服务异常: {e}")
        
        receiver_thread = threading.Thread(target=run_receiver, name="ConfigReceiver")
        receiver_thread.daemon = True
        receiver_thread.start()
        self.threads.append(receiver_thread)
        print("配置接收服务线程已启动")
    
    def stop(self):
        """停止所有服务"""
        if not self.running:
            return
        
        print("\n正在停止服务...")
        self.running = False
        
        # 停止文件监听服务
        if self.file_observer:
            try:
                self.file_observer.StopObserver()
                print("文件监听服务已停止")
            except Exception as e:
                print(f"停止文件监听服务失败: {e}")
        
        # 停止配置接收服务（通过关闭socket）
        if self.config_receiver:
            try:
                self.config_receiver.stop()
                # print("配置接收服务已停止")
            except Exception as e:
                print(f"停止配置接收服务失败: {e}")
        
        # 等待所有线程结束
        for thread in self.threads:
            if thread.is_alive():
                print(f"等待线程 {thread.name} 结束...")
                thread.join(timeout=5)
                if thread.is_alive():
                    print(f"线程 {thread.name} 未能在超时时间内结束")
        
        print("所有服务已停止")
    
    def restart_file_observer(self, new_config=None):
        """重启文件监听服务（用于配置更新）"""
        print("重启文件监听服务...")
        
        # 停止当前的文件监听服务
        if self.file_observer:
            try:
                self.file_observer.StopObserver()
            except Exception as e:
                print(f"停止文件监听服务失败: {e}")
        
        # 更新配置
        if new_config:
            self.config = new_config
        
        # 重新启动文件监听服务
        self._start_file_observer()
        print("文件监听服务重启完成")
    
    def get_status(self):
        """获取服务状态"""
        status = {
            'running': self.running,
            'file_observer': self.file_observer is not None,
            'config_receiver': self.config_receiver is not None,
            'threads': len([t for t in self.threads if t.is_alive()]),
            'config_items': len(self.config) if self.config else 0
        }
        return status

def main():
    """主函数"""
    app_manager = ApplicationManager()
    
    try:
        app_manager.start()
    except Exception as e:
        print(f"应用程序异常: {e}")
        app_manager.stop()
        sys.exit(1)

if __name__ == '__main__':
    main()