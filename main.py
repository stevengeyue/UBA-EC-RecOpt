#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商用户行为分析推荐系统 - 主程序
整合数据采集、推荐引擎、A/B测试和可视化
"""

import sys
import os
import time
import json
import threading
from datetime import datetime, timedelta

# 添加项目路径
sys.path.append('.')

def run_etl_pipeline():
    """运行ETL数据管道"""
    print("=== 启动数据ETL管道 ===")
    try:
        from spark_etl.etl_pipeline import ETLPipeline
        pipeline = ETLPipeline()
        pipeline.run()
        print("[SUCCESS] ETL管道执行完成")
        return True
    except Exception as e:
        print(f"[ERROR] ETL管道执行失败: {e}")
        return False

def start_realtime_engine():
    """启动实时推荐引擎"""
    print("=== 启动实时推荐引擎 ===")
    try:
        from flink_realtime.realtime_recommendation import RealtimeEngine
        engine = RealtimeEngine()
        # 在后台线程中运行
        engine_thread = threading.Thread(target=engine.start, daemon=True)
        engine_thread.start()
        print("[SUCCESS] 实时推荐引擎已启动")
        return True
    except Exception as e:
        print(f"[ERROR] 实时推荐引擎启动失败: {e}")
        return False

def start_ab_testing():
    """启动A/B测试框架"""
    print("=== 启动A/B测试框架 ===")
    try:
        from ab_testing.experiment_manager import ABTestManager
        manager = ABTestManager()
        manager.start_experiment()
        print("[SUCCESS] A/B测试框架已启动")
        return True
    except Exception as e:
        print(f"[ERROR] A/B测试框架启动失败: {e}")
        return False

def start_visualization_dashboard():
    """启动可视化仪表盘"""
    print("=== 启动可视化仪表盘 ===")
    try:
        import subprocess
        import webbrowser
        
        # 启动仪表盘服务器
        dashboard_process = subprocess.Popen([
            sys.executable, 'dashboard/app.py'
        ], cwd=os.getcwd())
        
        # 等待服务器启动
        time.sleep(5)
        
        # 打开浏览器
        webbrowser.open('http://localhost:5000')
        print("[SUCCESS] 仪表盘已启动: http://localhost:5000")
        return dashboard_process
    except Exception as e:
        print(f"[ERROR] 仪表盘启动失败: {e}")
        return None

def simulate_user_behavior():
    """模拟用户行为数据"""
    print("=== 生成模拟用户行为数据 ===")
    try:
        from data_simulation.generate_data import DataGenerator
        generator = DataGenerator()
        generator.generate_all_data()
        print("[SUCCESS] 模拟数据生成完成")
        return True
    except Exception as e:
        print(f"[ERROR] 模拟数据生成失败: {e}")
        return False

def main():
    """主函数"""
    print("电商用户行为分析推荐系统")
    print("=" * 60)
    
    dashboard_process = None
    
    try:
        # 1. 生成模拟数据
        if not simulate_user_behavior():
            print("[WARNING] 使用现有数据继续运行")
        
        # 2. 运行ETL管道
        if not run_etl_pipeline():
            print("[ERROR] ETL管道失败，系统无法继续运行")
            return
        
        # 3. 启动实时推荐引擎
        if not start_realtime_engine():
            print("[WARNING] 实时引擎启动失败，继续运行其他模块")
        
        # 4. 启动A/B测试
        if not start_ab_testing():
            print("[WARNING] A/B测试启动失败，继续运行其他模块")
        
        # 5. 启动可视化仪表盘
        dashboard_process = start_visualization_dashboard()
        if not dashboard_process:
            print("[ERROR] 仪表盘启动失败，系统无法提供可视化界面")
            return
        
        print("\n" + "=" * 60)
        print("系统启动完成！")
        print("访问 http://localhost:5000 查看可视化仪表盘")
        print("按 Ctrl+C 停止系统")
        print("=" * 60)
        
        # 保持系统运行
        while True:
            time.sleep(1)
            
    except KeyboardInterrupt:
        print("\n[INFO] 系统正在停止...")
    except Exception as e:
        print(f"\n[ERROR] 系统运行错误: {e}")
    finally:
        # 清理资源
        if dashboard_process:
            print("[INFO] 停止仪表盘服务器...")
            dashboard_process.terminate()
            dashboard_process.wait()

if __name__ == "__main__":
    main()