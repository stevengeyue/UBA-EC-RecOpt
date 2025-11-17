#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商推荐系统完整管道运行脚本
按顺序执行数据生成、ETL处理、实时计算等模块
"""

import os
import sys
import time
import subprocess
import argparse
from datetime import datetime

class PipelineRunner:
    """管道运行器"""
    
    def __init__(self, data_dir='data', processed_dir='processed_data'):
        self.data_dir = data_dir
        self.processed_dir = processed_dir
        self.log_file = 'pipeline.log'
        
    def log_message(self, message: str):
        """记录日志消息"""
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        log_entry = f"[{timestamp}] {message}"
        
        print(log_entry)
        
        with open(self.log_file, 'a', encoding='utf-8') as f:
            f.write(log_entry + '\n')
            
    def run_data_simulation(self, user_count=1000, product_count=500, days=7):
        """运行数据模拟生成"""
        self.log_message("开始数据模拟生成...")
        
        cmd = [
            sys.executable, 'data_simulation/generate_data.py',
            '--users', str(user_count),
            '--products', str(product_count),
            '--days', str(days),
            '--output', self.data_dir
        ]
        
        try:
            result = subprocess.run(cmd, check=True, capture_output=True, text=True)
            self.log_message("数据模拟生成完成")
            return True
        except subprocess.CalledProcessError as e:
            self.log_message(f"数据模拟生成失败: {e}")
            return False
            
    def run_spark_etl(self):
        """运行Spark ETL处理"""
        self.log_message("开始Spark ETL处理...")
        
        # 检查Spark是否可用
        try:
            import pyspark
        except ImportError:
            self.log_message("警告: PySpark未安装，跳过ETL处理")
            return True
            
        cmd = [
            sys.executable, 'spark_etl/etl_pipeline.py',
            '--input', self.data_dir,
            '--output', self.processed_dir
        ]
        
        try:
            result = subprocess.run(cmd, check=True, capture_output=True, text=True)
            self.log_message("Spark ETL处理完成")
            return True
        except subprocess.CalledProcessError as e:
            self.log_message(f"Spark ETL处理失败: {e}")
            return False
            
    def start_realtime_service(self):
        """启动实时计算服务"""
        self.log_message("启动实时计算服务...")
        
        # 检查Flink是否可用
        try:
            import pyflink
        except ImportError:
            self.log_message("警告: PyFlink未安装，跳过实时计算")
            return True
            
        # 这里可以添加启动Flink作业的代码
        # 由于Flink作业通常需要集群环境，这里只做演示
        self.log_message("实时计算服务准备就绪（需要Flink集群环境）")
        return True
        
    def start_dashboard(self):
        """启动可视化仪表盘"""
        self.log_message("启动可视化仪表盘...")
        
        # 在后台启动仪表盘服务
        cmd = [sys.executable, 'dashboard/app.py']
        
        try:
            # 使用subprocess.Popen在后台启动
            process = subprocess.Popen(
                cmd, 
                stdout=subprocess.PIPE, 
                stderr=subprocess.PIPE,
                text=True
            )
            
            # 等待服务启动
            time.sleep(3)
            
            # 检查服务是否正常运行
            import requests
            try:
                response = requests.get('http://localhost:5000/api/dashboard/metrics', timeout=5)
                if response.status_code == 200:
                    self.log_message("可视化仪表盘启动成功")
                    return process
                else:
                    self.log_message("可视化仪表盘启动失败")
                    process.terminate()
                    return None
            except:
                self.log_message("可视化仪表盘启动失败")
                process.terminate()
                return None
                
        except Exception as e:
            self.log_message(f"启动可视化仪表盘失败: {e}")
            return None
            
    def start_feedback_service(self):
        """启动用户反馈服务"""
        self.log_message("启动用户反馈服务...")
        
        # 在后台启动反馈服务
        cmd = [sys.executable, 'user_feedback/feedback_service.py']
        
        try:
            # 使用subprocess.Popen在后台启动
            process = subprocess.Popen(
                cmd, 
                stdout=subprocess.PIPE, 
                stderr=subprocess.PIPE,
                text=True
            )
            
            # 等待服务启动
            time.sleep(3)
            
            # 检查服务是否正常运行
            import requests
            try:
                response = requests.get('http://localhost:8080/api/feedback/stats', timeout=5)
                if response.status_code == 200:
                    self.log_message("用户反馈服务启动成功")
                    return process
                else:
                    self.log_message("用户反馈服务启动失败")
                    process.terminate()
                    return None
            except:
                self.log_message("用户反馈服务启动失败")
                process.terminate()
                return None
                
        except Exception as e:
            self.log_message(f"启动用户反馈服务失败: {e}")
            return None
            
    def run_ab_testing(self):
        """运行A/B测试"""
        self.log_message("运行A/B测试实验...")
        
        cmd = [sys.executable, 'ab_testing/experiment_manager.py']
        
        try:
            result = subprocess.run(cmd, check=True, capture_output=True, text=True)
            self.log_message("A/B测试实验完成")
            return True
        except subprocess.CalledProcessError as e:
            self.log_message(f"A/B测试实验失败: {e}")
            return False
            
    def run_complete_pipeline(self, user_count=1000, product_count=500, days=7):
        """运行完整管道"""
        self.log_message("开始运行电商推荐系统完整管道")
        start_time = time.time()
        
        # 1. 数据模拟生成
        if not self.run_data_simulation(user_count, product_count, days):
            self.log_message("管道运行失败: 数据模拟生成错误")
            return False
            
        # 2. Spark ETL处理
        if not self.run_spark_etl():
            self.log_message("管道运行失败: Spark ETL处理错误")
            return False
            
        # 3. 实时计算服务
        if not self.start_realtime_service():
            self.log_message("管道运行失败: 实时计算服务错误")
            return False
            
        # 4. 启动可视化仪表盘
        dashboard_process = self.start_dashboard()
        if not dashboard_process:
            self.log_message("管道运行失败: 可视化仪表盘启动错误")
            return False
            
        # 5. 启动用户反馈服务
        feedback_process = self.start_feedback_service()
        if not feedback_process:
            self.log_message("管道运行失败: 用户反馈服务启动错误")
            dashboard_process.terminate()
            return False
            
        # 6. 运行A/B测试
        if not self.run_ab_testing():
            self.log_message("A/B测试运行失败，但管道继续运行")
            
        end_time = time.time()
        duration = end_time - start_time
        
        self.log_message(f"电商推荐系统管道运行完成！总耗时: {duration:.2f}秒")
        self.log_message("服务运行中:")
        self.log_message("  - 可视化仪表盘: http://localhost:5000")
        self.log_message("  - 用户反馈服务: http://localhost:8080")
        
        return True

def main():
    parser = argparse.ArgumentParser(description='电商推荐系统管道运行器')
    parser.add_argument('--users', type=int, default=1000, help='用户数量')
    parser.add_argument('--products', type=int, default=500, help='商品数量')
    parser.add_argument('--days', type=int, default=7, help='数据天数')
    parser.add_argument('--data-dir', type=str, default='data', help='数据目录')
    parser.add_argument('--processed-dir', type=str, default='processed_data', help='处理数据目录')
    
    args = parser.parse_args()
    
    runner = PipelineRunner(args.data_dir, args.processed_dir)
    success = runner.run_complete_pipeline(args.users, args.products, args.days)
    
    if success:
        print("\n管道运行成功！")
        print("请访问以下地址查看系统:")
        print("  - 可视化仪表盘: http://localhost:5000")
        print("  - 用户反馈服务: http://localhost:8080")
        print("\n按Ctrl+C停止所有服务")
        
        # 保持服务运行
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            print("\n正在停止服务...")
    else:
        print("\n管道运行失败，请检查日志文件: pipeline.log")
        sys.exit(1)

if __name__ == "__main__":
    main()