#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
配置热更新功能测试脚本
演示如何使用 ConfigHotReloader 实现配置的热更新
"""

import time
import json
from config_hot_reload import ConfigHotReloader, ConfigUpdateResult

def test_config_hot_reload():
    """测试配置热更新功能"""
    print("=" * 70)
    print("配置热更新功能测试")
    print("=" * 70)
    
    # 创建配置热重载器
    reloader = ConfigHotReloader('config_example.json', check_interval=3)
    
    # 注册回调函数
    def on_update(result: ConfigUpdateResult):
        print(f"\n[回调通知] 配置已成功更新！")
        print(f"  - 变更数量: {len(result.changes)}")
        for change in result.changes:
            print(f"  * [{change.change_type.upper():8}] {change.path}")
            if change.change_type != 'removed':
                print(f"              新值: {change.new_value}")
    
    def on_error(error_msg: str):
        print(f"\n[错误通知] {error_msg}")
    
    reloader.register_update_callback(on_update)
    reloader.register_error_callback(on_error)
    
    # 显示初始配置
    print("\n1. 初始配置:")
    initial_config = reloader.get_current_config()
    print(json.dumps(initial_config, indent=2, ensure_ascii=False))
    
    # 启动自动监测
    print("\n2. 启动自动监测（每3秒检查一次）...")
    reloader.start_hot_reload()
    
    print("\n" + "=" * 70)
    print("测试说明：")
    print("  请在另一个终端修改 config_example.json 文件")
    print("  系统将自动检测变更并应用新配置")
    print("=" * 70)
    
    # 等待用户操作或超时
    try:
        for i in range(30):  # 等待30秒
            time.sleep(1)
            
            # 每10秒显示一次当前状态
            if (i + 1) % 10 == 0:
                current = reloader.get_current_config()
                history = reloader.get_update_history()
                print(f"\n[{i+1}s] 当前状态:")
                print(f"  - 监控路径数: {len(current)}")
                print(f"  - 更新历史记录: {len(history)} 条")
                
                if history:
                    last_update = history[-1]
                    if last_update.success:
                        print(f"  - 最后一次更新: 成功 ({len(last_update.changes)} 处变更)")
                    else:
                        print(f"  - 最后一次更新: 失败")
                        print(f"    错误: {last_update.error_message}")
        
    except KeyboardInterrupt:
        print("\n\n用户中断测试...")
    
    # 停止监测
    reloader.stop_hot_reload()
    print("\n3. 测试完成，已停止监测")
    
    # 显示最终状态
    final_config = reloader.get_current_config()
    print("\n4. 最终配置:")
    print(json.dumps(final_config, indent=2, ensure_ascii=False))
    
    # 显示更新历史
    history = reloader.get_update_history()
    print(f"\n5. 更新历史（共{len(history)}条）:")
    for idx, record in enumerate(history, 1):
        status = "✓ 成功" if record.success else "✗ 失败"
        print(f"   [{idx}] {record.timestamp.strftime('%H:%M:%S')} - {status}")
        if record.changes:
            for change in record.changes[:3]:
                print(f"       · [{change.change_type}] {change.path}")
            if len(record.changes) > 3:
                print(f"       ... 还有 {len(record.changes) - 3} 条")
        if not record.success and record.error_message:
            print(f"       错误: {record.error_message[:50]}...")
    
    print("\n" + "=" * 70)
    print("测试结束")
    print("=" * 70)

def test_manual_reload():
    """测试手动强制重载"""
    print("\n\n" + "=" * 70)
    print("手动强制重载测试")
    print("=" * 70)
    
    reloader = ConfigHotReloader('config_example.json')
    
    print("\n当前配置:")
    config = reloader.get_current_config()
    print(json.dumps(config, indent=2, ensure_ascii=False))
    
    print("\n执行强制重载...")
    result = reloader.force_reload()
    
    if result.success:
        print(f"\n✓ 重载成功！检测到 {len(result.changes)} 处变更")
        for change in result.changes[:5]:
            print(f"  - [{change.change_type}] {change.path}")
    else:
        print(f"\n✗ 重载失败: {result.error_message}")

def test_rollback():
    """测试配置回滚"""
    print("\n\n" + "=" * 70)
    print("配置回滚测试")
    print("=" * 70)
    
    reloader = ConfigHotReloader('config_example.json')
    
    original = reloader.get_current_config()
    print(f"\n原始配置: {len(original)} 个监控项")
    
    # 模拟一次更新
    print("\n执行一次更新...")
    result = reloader.force_reload()
    
    if result.success and result.changes:
        print(f"更新后: {len(reloader.get_current_config())} 个监控项")
        
        # 执行回滚
        print("\n执行回滚...")
        success = reloader.rollback_config()
        
        if success:
            rolled_back = reloader.get_current_config()
            print(f"回滚后: {len(rolled_back)} 个监控项")
            print("✓ 回滚成功！")
        else:
            print("✗ 回滚失败（没有可回滚的版本）")

if __name__ == '__main__':
    import sys
    
    if len(sys.argv) > 1:
        test_mode = sys.argv[1]
        if test_mode == 'manual':
            test_manual_reload()
        elif test_mode == 'rollback':
            test_rollback()
        else:
            print(f"未知测试模式: {test_mode}")
            print("用法: python test_hot_reload.py [auto|manual|rollback]")
    else:
        # 默认运行自动监测测试
        test_config_hot_reload()
