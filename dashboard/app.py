#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
增强版电商推荐系统可视化仪表盘
包含推荐效果对比、用户反馈接口和实时监控功能
"""

from flask import Flask, render_template, request, jsonify, send_file
from flask_socketio import SocketIO, emit
from flask_cors import CORS
import pandas as pd
import numpy as np
import json
import time
import threading
from datetime import datetime, timedelta
import sqlite3
import os
from typing import Dict, List, Optional, Any
import logging

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

app = Flask(__name__)
app.config['SECRET_KEY'] = 'recommendation_system_secret_key'
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

class EnhancedDataGenerator:
    """增强版数据生成器"""
    
    def __init__(self):
        self.users = []
        self.products = []
        self.behaviors = []
        self.recommendations = []
        self.feedbacks = []
        self.ab_test_results = {}
        
        # 初始化数据
        self._initialize_data()
    
    def _initialize_data(self):
        """初始化模拟数据"""
        # 生成用户数据
        for i in range(1, 101):
            self.users.append({
                'user_id': f'user_{i}',
                'age_group': np.random.choice(['18-25', '26-35', '36-45', '46-55', '56+']),
                'gender': np.random.choice(['male', 'female']),
                'vip_level': np.random.choice([0, 1, 2], p=[0.7, 0.2, 0.1]),
                'registration_date': (datetime.now() - timedelta(days=np.random.randint(1, 365))).isoformat()
            })
        
        # 生成商品数据
        categories = ['electronics', 'clothing', 'books', 'home', 'sports', 'beauty']
        for i in range(1, 201):
            self.products.append({
                'product_id': f'product_{i}',
                'category': np.random.choice(categories),
                'price': round(np.random.uniform(10, 500), 2),
                'rating': round(np.random.uniform(3.0, 5.0), 1),
                'popularity': np.random.randint(1, 100)
            })
    
    def generate_realtime_data(self):
        """生成实时数据流"""
        while True:
            # 生成用户行为数据
            behavior = self._generate_behavior()
            self.behaviors.append(behavior)
            
            # 生成推荐结果
            recommendation = self._generate_recommendation(behavior['user_id'])
            self.recommendations.append(recommendation)
            
            # 生成A/B测试结果
            ab_result = self._generate_ab_test_result()
            self.ab_test_results[datetime.now().isoformat()] = ab_result
            
            # 发送实时数据到前端
            socketio.emit('realtime_data', {
                'behavior': behavior,
                'recommendation': recommendation,
                'ab_test_result': ab_result,
                'timestamp': datetime.now().isoformat()
            })
            
            time.sleep(2)  # 每2秒生成一条数据
    
    def _generate_behavior(self) -> Dict:
        """生成用户行为数据"""
        user = np.random.choice(self.users)
        product = np.random.choice(self.products)
        
        behavior_types = ['view', 'click', 'add_to_cart', 'purchase', 'favorite']
        behavior_weights = [0.4, 0.3, 0.15, 0.1, 0.05]
        
        return {
            'user_id': user['user_id'],
            'product_id': product['product_id'],
            'behavior_type': np.random.choice(behavior_types, p=behavior_weights),
            'timestamp': datetime.now().isoformat(),
            'session_id': f"session_{np.random.randint(1, 1000)}",
            'page_position': np.random.randint(1, 10),
            'source': np.random.choice(['homepage', 'search', 'recommendation', 'category']),
            'duration': np.random.randint(1, 300)  # 停留时长(秒)
        }
    
    def _generate_recommendation(self, user_id: str) -> Dict:
        """生成推荐结果"""
        algorithms = ['collaborative_filtering', 'content_based', 'hybrid', 'real_time']
        
        # 为每个算法生成推荐商品
        recommended_products = []
        for algorithm in algorithms:
            products = np.random.choice(self.products, size=5, replace=False)
            recommended_products.extend([{
                'product_id': p['product_id'],
                'algorithm': algorithm,
                'score': round(np.random.uniform(0.5, 1.0), 3),
                'position': i + 1
            } for i, p in enumerate(products)])
        
        return {
            'user_id': user_id,
            'recommendations': recommended_products,
            'timestamp': datetime.now().isoformat(),
            'algorithm_performance': {
                'collaborative_filtering': {
                    'ctr': round(np.random.uniform(0.01, 0.05), 4),
                    'conversion_rate': round(np.random.uniform(0.001, 0.01), 4)
                },
                'content_based': {
                    'ctr': round(np.random.uniform(0.01, 0.05), 4),
                    'conversion_rate': round(np.random.uniform(0.001, 0.01), 4)
                },
                'hybrid': {
                    'ctr': round(np.random.uniform(0.02, 0.06), 4),
                    'conversion_rate': round(np.random.uniform(0.002, 0.015), 4)
                },
                'real_time': {
                    'ctr': round(np.random.uniform(0.015, 0.055), 4),
                    'conversion_rate': round(np.random.uniform(0.0015, 0.012), 4)
                }
            }
        }
    
    def _generate_ab_test_result(self) -> Dict:
        """生成A/B测试结果"""
        algorithms = ['control', 'treatment_1', 'treatment_2']
        
        results = {}
        for algorithm in algorithms:
            results[algorithm] = {
                'ctr': round(np.random.uniform(0.01, 0.08), 4),
                'conversion_rate': round(np.random.uniform(0.001, 0.02), 4),
                'gmv': round(np.random.uniform(1000, 10000), 2),
                'average_order_value': round(np.random.uniform(50, 200), 2),
                'user_retention': round(np.random.uniform(0.1, 0.5), 3),
                'sample_size': np.random.randint(500, 2000),
                'statistical_significance': np.random.choice([True, False], p=[0.3, 0.7])
            }
        
        return results
    
    def get_core_metrics(self) -> Dict:
        """获取核心指标"""
        # 计算各种指标
        total_users = len(self.users)
        total_products = len(self.products)
        
        # 今日指标
        today = datetime.now().date()
        today_behaviors = [b for b in self.behaviors 
                          if datetime.fromisoformat(b['timestamp']).date() == today]
        
        today_views = len([b for b in today_behaviors if b['behavior_type'] == 'view'])
        today_clicks = len([b for b in today_behaviors if b['behavior_type'] == 'click'])
        today_purchases = len([b for b in today_behaviors if b['behavior_type'] == 'purchase'])
        
        # 计算CTR和转化率
        ctr = today_clicks / today_views if today_views > 0 else 0
        conversion_rate = today_purchases / today_views if today_views > 0 else 0
        
        # 计算GMV
        gmv = sum([b.get('price', 0) for b in today_behaviors 
                  if b['behavior_type'] == 'purchase'])
        
        return {
            'total_users': total_users,
            'total_products': total_products,
            'today_views': today_views,
            'today_clicks': today_clicks,
            'today_purchases': today_purchases,
            'ctr': round(ctr, 4),
            'conversion_rate': round(conversion_rate, 4),
            'gmv': round(gmv, 2),
            'timestamp': datetime.now().isoformat()
        }
    
    def get_user_behavior_analysis(self) -> Dict:
        """获取用户行为分析"""
        if not self.behaviors:
            return {}
        
        # 转换为DataFrame进行分析
        df = pd.DataFrame(self.behaviors)
        
        # 行为类型分布
        behavior_distribution = df['behavior_type'].value_counts().to_dict()
        
        # 用户活跃度分析
        user_activity = df.groupby('user_id').size().describe().to_dict()
        
        # 时间序列分析
        df['hour'] = pd.to_datetime(df['timestamp']).dt.hour
        hourly_activity = df.groupby('hour').size().to_dict()
        
        # 商品热度分析
        product_popularity = df['product_id'].value_counts().head(10).to_dict()
        
        return {
            'behavior_distribution': behavior_distribution,
            'user_activity': user_activity,
            'hourly_activity': hourly_activity,
            'top_products': product_popularity
        }
    
    def get_recommendation_performance(self) -> Dict:
        """获取推荐算法性能"""
        if not self.recommendations:
            return {}
        
        # 算法性能对比
        algorithm_performance = {}
        for rec in self.recommendations:
            for algo, metrics in rec['algorithm_performance'].items():
                if algo not in algorithm_performance:
                    algorithm_performance[algo] = {'ctr': [], 'conversion_rate': []}
                
                algorithm_performance[algo]['ctr'].append(metrics['ctr'])
                algorithm_performance[algo]['conversion_rate'].append(metrics['conversion_rate'])
        
        # 计算平均性能
        avg_performance = {}
        for algo, metrics in algorithm_performance.items():
            avg_performance[algo] = {
                'avg_ctr': round(np.mean(metrics['ctr']), 4),
                'avg_conversion_rate': round(np.mean(metrics['conversion_rate']), 4),
                'total_recommendations': len(metrics['ctr'])
            }
        
        return avg_performance
    
    def get_ab_test_results(self) -> Dict:
        """获取A/B测试结果"""
        return self.ab_test_results

class FeedbackManager:
    """用户反馈管理器"""
    
    def __init__(self, db_path: str = 'feedback.db'):
        self.db_path = db_path
        self._init_database()
    
    def _init_database(self):
        """初始化数据库"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS feedback (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                product_id TEXT NOT NULL,
                feedback_type TEXT NOT NULL,
                rating INTEGER,
                comment TEXT,
                timestamp TEXT NOT NULL,
                algorithm TEXT,
                session_id TEXT
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def record_feedback(self, feedback_data: Dict) -> bool:
        """记录用户反馈"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO feedback 
                (user_id, product_id, feedback_type, rating, comment, timestamp, algorithm, session_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                feedback_data.get('user_id'),
                feedback_data.get('product_id'),
                feedback_data.get('feedback_type'),
                feedback_data.get('rating'),
                feedback_data.get('comment'),
                datetime.now().isoformat(),
                feedback_data.get('algorithm'),
                feedback_data.get('session_id')
            ))
            
            conn.commit()
            conn.close()
            
            # 发送实时反馈通知
            socketio.emit('new_feedback', {
                'user_id': feedback_data.get('user_id'),
                'product_id': feedback_data.get('product_id'),
                'feedback_type': feedback_data.get('feedback_type'),
                'timestamp': datetime.now().isoformat()
            })
            
            return True
            
        except Exception as e:
            logging.error(f"记录反馈失败: {e}")
            return False
    
    def get_feedback_stats(self) -> Dict:
        """获取反馈统计"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 总反馈数量
            cursor.execute('SELECT COUNT(*) FROM feedback')
            total_feedback = cursor.fetchone()[0]
            
            # 反馈类型分布
            cursor.execute('SELECT feedback_type, COUNT(*) FROM feedback GROUP BY feedback_type')
            type_distribution = dict(cursor.fetchall())
            
            # 评分分布
            cursor.execute('SELECT rating, COUNT(*) FROM feedback WHERE rating IS NOT NULL GROUP BY rating')
            rating_distribution = dict(cursor.fetchall())
            
            # 最近反馈
            cursor.execute('SELECT * FROM feedback ORDER BY timestamp DESC LIMIT 10')
            recent_feedback = cursor.fetchall()
            
            conn.close()
            
            return {
                'total_feedback': total_feedback,
                'type_distribution': type_distribution,
                'rating_distribution': rating_distribution,
                'recent_feedback': recent_feedback
            }
            
        except Exception as e:
            logging.error(f"获取反馈统计失败: {e}")
            return {}

# 全局实例
data_generator = EnhancedDataGenerator()
feedback_manager = FeedbackManager()

@app.route('/')
def index():
    """主页面"""
    return render_template('index.html')

@app.route('/api/core_metrics')
def get_core_metrics_api():
    """获取核心指标API"""
    metrics = data_generator.get_core_metrics()
    return jsonify(metrics)

@app.route('/api/user_behavior')
def get_user_behavior_api():
    """获取用户行为分析API"""
    analysis = data_generator.get_user_behavior_analysis()
    return jsonify(analysis)

@app.route('/api/recommendation_performance')
def get_recommendation_performance_api():
    """获取推荐算法性能API"""
    performance = data_generator.get_recommendation_performance()
    return jsonify(performance)

@app.route('/api/ab_test_results')
def get_ab_test_results_api():
    """获取A/B测试结果API"""
    results = data_generator.get_ab_test_results()
    return jsonify(results)

@app.route('/api/feedback', methods=['POST'])
def submit_feedback_api():
    """提交用户反馈API"""
    try:
        feedback_data = request.get_json()
        
        # 验证必要字段
        required_fields = ['user_id', 'product_id', 'feedback_type']
        for field in required_fields:
            if field not in feedback_data:
                return jsonify({'error': f'缺少必要字段: {field}'}), 400
        
        # 记录反馈
        success = feedback_manager.record_feedback(feedback_data)
        
        if success:
            return jsonify({'message': '反馈提交成功'}), 200
        else:
            return jsonify({'error': '反馈提交失败'}), 500
            
    except Exception as e:
        logging.error(f"处理反馈提交失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/feedback/stats')
def get_feedback_stats_api():
    """获取反馈统计API"""
    stats = feedback_manager.get_feedback_stats()
    return jsonify(stats)

@app.route('/api/dashboard_data')
def get_dashboard_data():
    """获取仪表盘完整数据"""
    data = {
        'core_metrics': data_generator.get_core_metrics(),
        'user_behavior': data_generator.get_user_behavior_analysis(),
        'recommendation_performance': data_generator.get_recommendation_performance(),
        'ab_test_results': data_generator.get_ab_test_results(),
        'feedback_stats': feedback_manager.get_feedback_stats(),
        'timestamp': datetime.now().isoformat()
    }
    return jsonify(data)

@socketio.on('connect')
def handle_connect():
    """处理WebSocket连接"""
    logging.info('客户端已连接')
    emit('connected', {'message': '连接成功', 'timestamp': datetime.now().isoformat()})

@socketio.on('disconnect')
def handle_disconnect():
    """处理WebSocket断开"""
    logging.info('客户端已断开')

def start_data_generation():
    """启动数据生成线程"""
    data_generator.generate_realtime_data()

if __name__ == '__main__':
    # 启动数据生成线程
    data_thread = threading.Thread(target=start_data_generation, daemon=True)
    data_thread.start()
    
    logging.info("启动增强版推荐系统可视化仪表盘...")
    
    # 启动Flask应用
    socketio.run(app, host='0.0.0.0', port=5000, debug=True)