#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
测试脚本：验证socket和file_observer并发运行
"""

import threading
import time
import json
import socket
from main import ApplicationManager

def test_concurrent_services():
    """测试并发服务"""
    print("=" * 60)
    print("测试并发服务运行")
    print("=" * 60)
    
    # 启动应用管理器
    app_manager = ApplicationManager()
    
    def start_app():
        """在独立线程中启动应用"""
        app_manager.start()
    
    # 启动应用线程
    app_thread = threading.Thread(target=start_app, name="Application")
    app_thread.daemon = True
    app_thread.start()
    
    # 等待服务启动
    time.sleep(3)
    
    print("\n检查服务状态...")
    status = app_manager.get_status()
    print(f"运行状态: {status['running']}")
    print(f"文件监听服务: {status['file_observer']}")
    print(f"配置接收服务: {status['config_receiver']}")
    print(f"活跃线程数: {status['threads']}")
    print(f"配置项数量: {status['config_items']}")
    
    # 测试配置推送
    print("\n测试配置推送...")
    test_config_push()
    
    # 等待一段时间观察运行
    print("\n服务运行中，等待10秒...")
    time.sleep(10)
    
    # 再次检查状态
    print("\n再次检查服务状态...")
    status = app_manager.get_status()
    print(f"活跃线程数: {status['threads']}")
    
    # 优雅关闭
    print("\n正在关闭服务...")
    app_manager.stop()
    
    print("测试完成！")

def test_config_push():
    """测试配置推送功能"""
    try:
        # 创建测试配置
        test_config = [
            {
                "code": "TEST01",
                "name": "Test Monitor",
                "processing_mode": "local",
                "delay": 0,
                "handler_mode": 2,
                "max_workers": 5,
                "monitor_path": "./test_monitor",
                "process_exsit_files": False,
                "reserve_file": True,
                "analyze_file": True,
                "archive": False,
                "db_infos": []
            }
        ]
        
        # 连接到配置接收服务
        client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_socket.connect(('localhost', 9000))
        
        # 发送配置
        message = {
            "type": "config",
            "config": test_config
        }
        
        client_socket.send(json.dumps(message).encode('utf-8'))
        
        # 接收响应
        response = client_socket.recv(1024).decode('utf-8')
        response_data = json.loads(response)
        
        print(f"配置推送响应: {response_data}")
        
        client_socket.close()
        
    except Exception as e:
        print(f"配置推送测试失败: {e}")

def test_file_monitoring():
    """测试文件监控功能"""
    import os
    
    # 创建测试目录
    test_dir = "./test_monitor"
    if not os.path.exists(test_dir):
        os.makedirs(test_dir)
    
    # 创建测试文件
    test_file = os.path.join(test_dir, "test_file.txt")
    with open(test_file, 'w') as f:
        f.write("测试文件内容")
    
    print(f"创建测试文件: {test_file}")
    
    # 等待文件处理
    time.sleep(2)
    
    # 清理测试文件
    if os.path.exists(test_file):
        os.remove(test_file)
        print(f"删除测试文件: {test_file}")

if __name__ == '__main__':
    try:
        test_concurrent_services()
    except KeyboardInterrupt:
        print("\n测试被用户中断")
    except Exception as e:
        print(f"测试异常: {e}")
        import traceback
        traceback.print_exc()