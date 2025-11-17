#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import sys
import os
import time
import json
import threading
import subprocess
import webbrowser
from datetime import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('recommendation_system.log'),
        logging.StreamHandler()
    ]
)

class RecommendationSystem:
    
    def __init__(self):
        self.running = False
        self.processes = []
        
    def check_dependencies(self):
        print("🔍 检查系统依赖...")
        
        required_packages = [
            'flask', 'flask-socketio', 'flask-cors', 'pandas', 'numpy',
            'redis', 'sqlite3', 'matplotlib', 'seaborn', 'plotly'
        ]
        
        missing_packages = []
        for package in required_packages:
            try:
                __import__(package)
            except ImportError:
                missing_packages.append(package)
        
        if missing_packages:
            print(f"❌ 缺少依赖包: {', '.join(missing_packages)}")
            print("📦 正在安装缺失的依赖包...")
            
            for package in missing_packages:
                try:
                    subprocess.check_call([sys.executable, '-m', 'pip', 'install', package])
                    print(f"✅ 已安装 {package}")
                except subprocess.CalledProcessError:
                    print(f"❌ 安装 {package} 失败")
                    return False
        
        print("✅ 所有依赖包已就绪")
        return True
    
    def generate_sample_data(self):
        print("📊 生成示例数据...")
        try:
            from enhanced_data_generator import EnhancedDataGenerator
            generator = EnhancedDataGenerator()
            generator.generate_all_data()
            print("✅ 示例数据生成完成")
            return True
        except Exception as e:
            print(f"❌ 生成示例数据失败: {e}")
            return False
    
    def start_dashboard(self):
        print("🚀 启动可视化仪表盘...")
        try:
            dashboard_process = subprocess.Popen([
                sys.executable, 'enhanced_dashboard.py'
            ], cwd='dashboard')
            
            self.processes.append(dashboard_process)
            time.sleep(3)
            
            webbrowser.open('http://localhost:8080')
            print("✅ 仪表盘已启动: http://localhost:8080")
            return True
            
        except Exception as e:
            print(f"❌ 仪表盘启动失败: {e}")
            return False
    
    def start_data_processor(self):
        print("⚙️ 启动数据处理器...")
        try:
            processor_process = subprocess.Popen([
                sys.executable, 'enhanced_processor.py'
            ], cwd='spark_etl')
            
            self.processes.append(processor_process)
            time.sleep(2)
            print("✅ 数据处理器已启动")
            return True
            
        except Exception as e:
            print(f"❌ 数据处理器启动失败: {e}")
            return False
    
    def start_recommendation_engine(self):
        print("🎯 启动推荐引擎...")
        try:
            engine_process = subprocess.Popen([
                sys.executable, 'enhanced_recommendation.py'
            ], cwd='flink_realtime')
            
            self.processes.append(engine_process)
            time.sleep(2)
            print("✅ 推荐引擎已启动")
            return True
            
        except Exception as e:
            print(f"❌ 推荐引擎启动失败: {e}")
            return False
    
    def cleanup(self):
        print("🧹 正在清理资源...")
        for process in self.processes:
            try:
                process.terminate()
                process.wait(timeout=5)
            except:
                try:
                    process.kill()
                except:
                    pass
        
        print("✅ 资源清理完成")
    
    def run(self):
        print("🎉 欢迎使用增强版电商推荐系统！")
        print("=" * 60)
        
        if not self.check_dependencies():
            print("❌ 依赖检查失败，系统无法启动")
            return
        
        try:
            self.generate_sample_data()
            
            self.start_data_processor()
            
            self.start_recommendation_engine()
            
            self.start_dashboard()
            
            print("\n" + "=" * 60)
            print("🎊 系统启动完成！")
            print("🌐 访问 http://localhost:8080 查看可视化仪表盘")
            print("📊 系统包含以下功能模块：")
            print("   • 实时用户行为分析")
            print("   • 推荐算法效果对比")
            print("   • A/B测试结果展示")
            print("   • 用户反馈收集")
            print("   • 交互式数据探索")
            print("\n⚠️  按 Ctrl+C 停止系统")
            print("=" * 60)
            
            self.running = True
            
            while self.running:
                time.sleep(1)
                
        except KeyboardInterrupt:
            print("\n👋 用户请求停止系统...")
        except Exception as e:
            print(f"\n❌ 系统运行错误: {e}")
            logging.error(f"系统运行错误: {e}", exc_info=True)
        finally:
            self.cleanup()
            print("👋 感谢使用电商推荐系统！")

def main():
    system = RecommendationSystem()
    system.run()

if __name__ == "__main__":
    main()