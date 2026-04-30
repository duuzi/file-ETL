import socket
import json
import threading
import time

class ConfigReceiver:
    def __init__(self, listen_port=9000):
        self.port = listen_port
        self.current_config = {}
        self.server_socket = None
        self.running = False
        
    def start(self):
        """启动配置接收服务"""
        self.running = True
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind(('0.0.0.0', self.port))
        self.server_socket.listen(5)
        self.server_socket.settimeout(1.0)  # 设置超时以便定期检查running状态
        
        print(f"配置接收服务启动，监听端口 {self.port}")
        
        try:
            while self.running:
                try:
                    client_socket, addr = self.server_socket.accept()
                    # 每个连接独立处理
                    client_thread = threading.Thread(target=self._handle_push, args=(client_socket, addr))
                    client_thread.daemon = True
                    client_thread.start()
                except socket.timeout:
                    # 超时是正常的，继续循环检查running状态
                    continue
                except Exception as e:
                    if self.running:  # 只有在运行状态下才打印错误
                        print(f"接受连接失败: {e}")
        finally:
            self._cleanup()
    
    def _handle_push(self, client_socket, addr):
        """处理客户端连接"""
        try:
            print(f"收到来自 {addr} 的配置推送")
            data = client_socket.recv(4096).decode()
            message = json.loads(data)
            
            if message.get('type') == 'config':
                new_config = message.get('config')
                print(f"收到新配置: {new_config}")
                
                # 应用配置
                self._apply_config(new_config)
                
                # 返回确认
                client_socket.send(b'{"status":"ok"}')
        except Exception as e:
            print(f"处理配置失败: {e}")
            try:
                client_socket.send(b'{"status":"error","message":"' + str(e).encode() + b'"}')
            except:
                pass
        finally:
            client_socket.close()
    
    def _apply_config(self, config):
        """应用新配置"""
        self.current_config = config
        # 这里可以添加配置热更新的逻辑
        # 例如：通知其他组件配置已更新
        print("配置已更新")
    
    def stop(self):
        """停止配置接收服务"""
        print("正在停止配置接收服务...")
        self.running = False
        
        # 关闭服务器socket
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass
        
        print("配置接收服务已停止")
    
    def _cleanup(self):
        """清理资源"""
        if self.server_socket:
            try:
                self.server_socket.close()
            except:
                pass

if __name__ == '__main__':
    # 启动客户端接收服务
    receiver = ConfigReceiver()
    try:
        receiver.start()
    except KeyboardInterrupt:
        print("\n收到键盘中断信号")
        receiver.stop()
