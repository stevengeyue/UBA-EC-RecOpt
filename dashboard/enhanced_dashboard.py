#!/usr/bin/env python3
# -*- coding: utf-8 -*-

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
import plotly.graph_objects as go
from plotly.subplots import make_subplots

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

app = Flask(__name__)
app.config['SECRET_KEY'] = 'enhanced_recommendation_system'
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*")

class EnhancedRecommendationDashboard:
    
    def __init__(self):
        self.users = []
        self.products = []
        self.behaviors = []
        self.recommendations = []
        self.feedbacks = []
        self.ab_test_results = {}
        
        self.algorithm_weights = {
            'collaborative_filtering': 0.4,
            'content_based': 0.3,
            'hybrid': 0.2,
            'real_time': 0.1
        }
        
        self.algorithm_performance_history = {
            'collaborative_filtering': [],
            'content_based': [],
            'hybrid': [],
            'real_time': []
        }
        
        self._initialize_data()
    
    def _initialize_data(self):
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
        while True:
            # 生成用户行为数据
            behavior = self._generate_behavior()
            self.behaviors.append(behavior)
            
            # 生成推荐结果
            recommendation = self._generate_recommendation(behavior['user_id'])
            self.recommendations.append(recommendation)
            
            # 更新算法性能历史
            self._update_algorithm_performance(recommendation)
            
            # 发送实时数据到前端
            socketio.emit('realtime_data', {
                'behavior': behavior,
                'recommendation': recommendation,
                'algorithm_weights': self.algorithm_weights,
                'timestamp': datetime.now().isoformat()
            })
            
            time.sleep(3)  # 每3秒生成一条数据
    
    def _generate_behavior(self) -> Dict:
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
            'duration': np.random.randint(1, 300)
        }
    
    def _generate_recommendation(self, user_id: str) -> Dict:
        algorithms = ['collaborative_filtering', 'content_based', 'hybrid', 'real_time']
        
        selected_algorithm = np.random.choice(
            algorithms, 
            p=[self.algorithm_weights[algo] for algo in algorithms]
        )
        
        recommended_products = []
        for algorithm in algorithms:
            products = np.random.choice(self.products, size=5, replace=False)
            recommended_products.extend([{
                'product_id': p['product_id'],
                'algorithm': algorithm,
                'score': round(np.random.uniform(0.5, 1.0), 3),
                'position': i + 1,
                'selected': algorithm == selected_algorithm
            } for i, p in enumerate(products)])
        
        algorithm_performance = {}
        for algorithm in algorithms:
            ctr = min(0.2, max(0.001, np.random.uniform(0.01, 0.08)))
            conversion_rate = min(ctr * 0.3, max(0.0001, np.random.uniform(0.001, 0.01)))
            
            algorithm_performance[algorithm] = {
                'ctr': round(ctr, 4),
                'conversion_rate': round(conversion_rate, 4),
                'user_satisfaction': round(np.random.uniform(0.7, 0.95), 3)
            }
        
        return {
            'user_id': user_id,
            'recommendations': recommended_products,
            'selected_algorithm': selected_algorithm,
            'timestamp': datetime.now().isoformat(),
            'algorithm_performance': algorithm_performance
        }
    
    def _update_algorithm_performance(self, recommendation: Dict):
        for algorithm, metrics in recommendation['algorithm_performance'].items():
            self.algorithm_performance_history[algorithm].append({
                'timestamp': recommendation['timestamp'],
                'ctr': metrics['ctr'],
                'conversion_rate': metrics['conversion_rate'],
                'user_satisfaction': metrics['user_satisfaction']
            })
            
            if len(self.algorithm_performance_history[algorithm]) > 100:
                self.algorithm_performance_history[algorithm] = self.algorithm_performance_history[algorithm][-100:]
    
    def adjust_algorithm_weights(self, feedback_data: Dict):
        algorithm = feedback_data.get('algorithm')
        feedback_type = feedback_data.get('feedback_type')
        rating = feedback_data.get('rating', 3)
        
        if not algorithm:
            return
        
        adjustment_factor = 0.01
        
        if feedback_type == 'explicit':
            if rating >= 4:
                adjustment = adjustment_factor * (rating - 3)
            else:
                adjustment = -adjustment_factor * (4 - rating)
        elif feedback_type == 'implicit':
            adjustment = adjustment_factor
        elif feedback_type == 'negative':
            adjustment = -adjustment_factor * 2
        
        self.algorithm_weights[algorithm] = max(0.05, min(0.8, 
            self.algorithm_weights[algorithm] + adjustment))
        
        total_weight = sum(self.algorithm_weights.values())
        for algo in self.algorithm_weights:
            self.algorithm_weights[algo] /= total_weight
        
        logging.info(f"算法权重已调整: {self.algorithm_weights}")
    
    def get_core_metrics(self) -> Dict:
        total_users = len(self.users)
        total_products = len(self.products)
        
        today = datetime.now().date()
        today_behaviors = [b for b in self.behaviors 
                          if datetime.fromisoformat(b['timestamp']).date() == today]
        
        today_views = len([b for b in today_behaviors if b['behavior_type'] == 'view'])
        today_clicks = len([b for b in today_behaviors if b['behavior_type'] == 'click'])
        today_purchases = len([b for b in today_behaviors if b['behavior_type'] == 'purchase'])
        
        ctr = today_clicks / today_views if today_views > 0 else 0
        conversion_rate = today_purchases / today_views if today_views > 0 else 0
        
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
            'algorithm_weights': self.algorithm_weights,
            'timestamp': datetime.now().isoformat()
        }
    
    def get_algorithm_comparison_chart(self):
        if not any(self.algorithm_performance_history.values()):
            return None
        
        algorithm_names = {
            'collaborative_filtering': '协同过滤',
            'content_based': '内容推荐',
            'hybrid': '混合推荐',
            'real_time': '实时推荐'
        }
        
        colors = {
            'collaborative_filtering': '#3B82F6',
            'content_based': '#10B981',
            'hybrid': '#8B5CF6',
            'real_time': '#F59E0B'
        }
        
        line_styles = {
            'collaborative_filtering': {'dash': 'solid', 'width': 3},
            'content_based': {'dash': 'dot', 'width': 3},
            'hybrid': {'dash': 'dash', 'width': 3},
            'real_time': {'dash': 'longdash', 'width': 3}
        }
        
        # 创建子图 - 分块排版
        fig = make_subplots(
            rows=2, cols=2,
            subplot_titles=(
                'CTR (点击率) 对比 (%)',
                '转化率对比 (%)',
                '用户满意度对比 (分)',
                '算法权重分布 (%)'
            ),
            specs=[[{"secondary_y": False}, {"secondary_y": False}],
                   [{"secondary_y": False}, {"secondary_y": False}]],
            vertical_spacing=0.15,
            horizontal_spacing=0.1
        )
        
        # CTR对比 - 折线图
        for algorithm, history in self.algorithm_performance_history.items():
            if history:
                timestamps = [h['timestamp'] for h in history]
                ctr_values = [h['ctr'] * 100 for h in history]  # 转换为百分比
                fig.add_trace(
                    go.Scatter(
                        x=timestamps, 
                        y=ctr_values, 
                        name=f'{algorithm_names[algorithm]}',
                        mode='lines+markers',
                        line=dict(
                            color=colors[algorithm],
                            **line_styles[algorithm]
                        ),
                        marker=dict(size=6),
                        showlegend=True  # 只在第一个子图显示图例
                    ),
                    row=1, col=1
                )
        
        # 转化率对比 - 折线图
        for algorithm, history in self.algorithm_performance_history.items():
            if history:
                timestamps = [h['timestamp'] for h in history]
                conversion_values = [h['conversion_rate'] * 100 for h in history]  # 转换为百分比
                fig.add_trace(
                    go.Scatter(
                        x=timestamps, 
                        y=conversion_values, 
                        name=f'{algorithm_names[algorithm]}',
                        mode='lines+markers',
                        line=dict(
                            color=colors[algorithm],
                            **line_styles[algorithm]
                        ),
                        marker=dict(size=6),
                        showlegend=False  # 不显示图例
                    ),
                    row=1, col=2
                )
        
        # 用户满意度 - 折线图
        for algorithm, history in self.algorithm_performance_history.items():
            if history:
                timestamps = [h['timestamp'] for h in history]
                satisfaction_values = [h['user_satisfaction'] for h in history]
                fig.add_trace(
                    go.Scatter(
                        x=timestamps, 
                        y=satisfaction_values, 
                        name=f'{algorithm_names[algorithm]}',
                        mode='lines+markers',
                        line=dict(
                            color=colors[algorithm],
                            **line_styles[algorithm]
                        ),
                        marker=dict(size=6),
                        showlegend=False  # 不显示图例
                    ),
                    row=2, col=1
                )
        
        # 算法权重分布 - 柱状图
        algorithms = list(self.algorithm_weights.keys())
        weights = [w * 100 for w in list(self.algorithm_weights.values())]  # 转换为百分比
        algorithm_labels = [algorithm_names[algo] for algo in algorithms]
        
        fig.add_trace(
            go.Bar(
                x=algorithm_labels, 
                y=weights, 
                name='算法权重',
                marker_color=[colors[algo] for algo in algorithms],
                text=[f'{w:.1f}%' for w in weights],  # 数据标签
                textposition='auto',
                showlegend=False
            ),
            row=2, col=2
        )
        
        # 统一布局设置
        fig.update_layout(
            height=450,
            font=dict(
                family="Microsoft YaHei, SimHei, sans-serif",
                size=12,
                color="#374151"
            ),
            paper_bgcolor="white",
            plot_bgcolor="white",
            showlegend=True,
            legend=dict(
                orientation="h",
                yanchor="bottom",
                y=-0.2,
                xanchor="center",
                x=0.5,
                bgcolor="rgba(255, 255, 255, 0.8)",
                bordercolor="#E5E7EB",
                borderwidth=1
            ),
            margin=dict(l=20, r=20, t=40, b=80),
            grid=dict(
                rows=2,
                columns=2,
                pattern="independent"
            )
        )
        
        # 简化网格线和坐标轴设置
        fig.update_xaxes(
            showgrid=True,
            gridwidth=1,
            gridcolor="#F3F4F6",
            zeroline=False,
            linecolor="#E5E7EB",
            linewidth=1
        )
        
        fig.update_yaxes(
            showgrid=True,
            gridwidth=1,
            gridcolor="#F3F4F6",
            zeroline=False,
            linecolor="#E5E7EB",
            linewidth=1,
            rangemode="tozero"
        )
        
        # 单独设置每个子图的图例
        for row in [1, 2]:
            for col in [1, 2]:
                if not (row == 2 and col == 2):  # 柱状图不需要图例
                    fig.update_xaxes(row=row, col=col, showline=True)
                    fig.update_yaxes(row=row, col=col, showline=True)
        
        return fig.to_json()

class EnhancedFeedbackManager:
    """增强版用户反馈管理器"""
    
    def __init__(self, db_path: str = 'enhanced_feedback.db'):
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
                session_id TEXT,
                recommendation_id TEXT
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def record_feedback(self, feedback_data: Dict) -> bool:
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO feedback 
                (user_id, product_id, feedback_type, rating, comment, timestamp, algorithm, session_id, recommendation_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                feedback_data.get('user_id'),
                feedback_data.get('product_id'),
                feedback_data.get('feedback_type'),
                feedback_data.get('rating'),
                feedback_data.get('comment'),
                datetime.now().isoformat(),
                feedback_data.get('algorithm'),
                feedback_data.get('session_id'),
                feedback_data.get('recommendation_id')
            ))
            
            conn.commit()
            conn.close()
            
            # 发送实时反馈通知
            socketio.emit('new_feedback', {
                'user_id': feedback_data.get('user_id'),
                'product_id': feedback_data.get('product_id'),
                'feedback_type': feedback_data.get('feedback_type'),
                'rating': feedback_data.get('rating'),
                'timestamp': datetime.now().isoformat()
            })
            
            return True
            
        except Exception as e:
            logging.error(f"记录反馈失败: {e}")
            return False
    
    def get_feedback_stats(self) -> Dict:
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
            
            # 算法反馈分布
            cursor.execute('SELECT algorithm, COUNT(*) FROM feedback WHERE algorithm IS NOT NULL GROUP BY algorithm')
            algorithm_distribution = dict(cursor.fetchall())
            
            # 最近反馈
            cursor.execute('''
                SELECT user_id, product_id, feedback_type, rating, comment, timestamp, algorithm 
                FROM feedback 
                ORDER BY timestamp DESC 
                LIMIT 10
            ''')
            recent_feedback = cursor.fetchall()
            
            conn.close()
            
            return {
                'total_feedback': total_feedback,
                'type_distribution': type_distribution,
                'rating_distribution': rating_distribution,
                'algorithm_distribution': algorithm_distribution,
                'recent_feedback': recent_feedback
            }
            
        except Exception as e:
            logging.error(f"获取反馈统计失败: {e}")
            return {}

# 全局实例
dashboard = EnhancedRecommendationDashboard()
feedback_manager = EnhancedFeedbackManager()

@app.route('/')
def index():
    return render_template('enhanced_index.html')

@app.route('/api/core_metrics')
def get_core_metrics_api():
    metrics = dashboard.get_core_metrics()
    return jsonify(metrics)

@app.route('/api/algorithm_comparison')
def get_algorithm_comparison_api():
    """获取算法对比图表API"""
    chart_data = dashboard.get_algorithm_comparison_chart()
    return jsonify({'chart': chart_data}) if chart_data else jsonify({'chart': None})

@app.route('/api/feedback', methods=['POST'])
def submit_feedback_api():
    try:
        feedback_data = request.get_json()
        
        # 记录反馈
        success = feedback_manager.record_feedback(feedback_data)
        
        # 根据反馈调整算法权重
        dashboard.adjust_algorithm_weights(feedback_data)
        
        return jsonify({
            'success': success,
            'message': '反馈提交成功' if success else '反馈提交失败',
            'updated_weights': dashboard.algorithm_weights
        })
        
    except Exception as e:
        logging.error(f"提交反馈失败: {e}")
        return jsonify({'success': False, 'message': str(e)}), 500

@app.route('/api/feedback_stats')
def get_feedback_stats_api():
    stats = feedback_manager.get_feedback_stats()
    return jsonify(stats)

@app.route('/api/reset_weights', methods=['POST'])
def reset_algorithm_weights_api():
    try:
        # 重置为默认权重
        dashboard.algorithm_weights = {
            'collaborative_filtering': 0.4,
            'content_based': 0.3,
            'hybrid': 0.2,
            'real_time': 0.1
        }
        
        return jsonify({
            'success': True,
            'message': '算法权重已重置',
            'weights': dashboard.algorithm_weights
        })
        
    except Exception as e:
        logging.error(f"重置权重失败: {e}")
        return jsonify({'success': False, 'message': str(e)}), 500

@socketio.on('connect')
def handle_connect():
    logging.info('客户端已连接')
    emit('connected', {'message': '连接成功', 'timestamp': datetime.now().isoformat()})

@socketio.on('disconnect')
def handle_disconnect():
    logging.info('客户端已断开连接')

def start_data_generation():
    thread = threading.Thread(target=dashboard.generate_realtime_data)
    thread.daemon = True
    thread.start()

if __name__ == '__main__':
    # 启动数据生成
    start_data_generation()
    
    # 启动Flask应用
    logging.info("增强版推荐系统仪表盘启动中...")
    print("仪表盘服务将在 http://localhost:5000 启动")
    socketio.run(app, host='127.0.0.1', port=5000, debug=False, use_reloader=False)