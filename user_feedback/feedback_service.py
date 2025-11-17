#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from flask import Flask, request, jsonify
from flask_cors import CORS
import sqlite3
import json
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import logging
from collections import defaultdict
import threading
import time

# 配置日志
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

app = Flask(__name__)
CORS(app)

class EnhancedFeedbackManager:
    
    def __init__(self, db_path: str = 'feedback.db'):
        self.db_path = db_path
        self.algorithm_weights = {
            'collaborative_filtering': 0.6,
            'content_based': 0.2,
            'real_time': 0.2
        }
        self.feedback_history = []
        self.weight_adjustment_history = []
        
        # 初始化数据库
        self._init_database()
        
        # 启动权重调整线程
        self._start_weight_adjustment_thread()
    
    def _init_database(self):
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # 创建反馈表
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
                recommendation_id TEXT,
                context_data TEXT
            )
        ''')
        
        # 创建权重调整历史表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS weight_adjustment_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT NOT NULL,
                algorithm_weights TEXT NOT NULL,
                adjustment_reason TEXT,
                performance_metrics TEXT
            )
        ''')
        
        conn.commit()
        conn.close()
    
    def record_feedback(self, feedback_data: Dict) -> Tuple[bool, str]:
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 验证必要字段
            required_fields = ['user_id', 'product_id', 'feedback_type']
            for field in required_fields:
                if field not in feedback_data:
                    return False, f'缺少必要字段: {field}'
            
            # 插入反馈记录
            cursor.execute('''
                INSERT INTO feedback 
                (user_id, product_id, feedback_type, rating, comment, timestamp, 
                 algorithm, session_id, recommendation_id, context_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', (
                feedback_data.get('user_id'),
                feedback_data.get('product_id'),
                feedback_data.get('feedback_type'),
                feedback_data.get('rating'),
                feedback_data.get('comment'),
                datetime.now().isoformat(),
                feedback_data.get('algorithm'),
                feedback_data.get('session_id'),
                feedback_data.get('recommendation_id'),
                json.dumps(feedback_data.get('context_data', {}))
            ))
            
            conn.commit()
            conn.close()
            
            # 添加到内存历史
            self.feedback_history.append({
                'timestamp': datetime.now().isoformat(),
                'feedback_data': feedback_data
            })
            
            # 触发权重调整分析
            self._analyze_feedback_for_weight_adjustment()
            
            return True, '反馈记录成功'
            
        except Exception as e:
            logging.error(f"记录反馈失败: {e}")
            return False, f'记录反馈失败: {str(e)}'
    
    def batch_record_feedback(self, feedback_list: List[Dict]) -> Dict:
        results = {
            'success_count': 0,
            'failed_count': 0,
            'errors': []
        }
        
        for feedback_data in feedback_list:
            success, message = self.record_feedback(feedback_data)
            if success:
                results['success_count'] += 1
            else:
                results['failed_count'] += 1
                results['errors'].append({
                    'feedback_data': feedback_data,
                    'error': message
                })
        
        return results
    
    def get_feedback_stats(self, time_range: str = '7d') -> Dict:
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 计算时间范围
            end_time = datetime.now()
            if time_range == '1d':
                start_time = end_time - timedelta(days=1)
            elif time_range == '7d':
                start_time = end_time - timedelta(days=7)
            elif time_range == '30d':
                start_time = end_time - timedelta(days=30)
            else:
                start_time = end_time - timedelta(days=7)  # 默认7天
            
            # 总反馈数量
            cursor.execute('SELECT COUNT(*) FROM feedback WHERE timestamp >= ?', 
                         (start_time.isoformat(),))
            total_feedback = cursor.fetchone()[0]
            
            # 反馈类型分布
            cursor.execute('''
                SELECT feedback_type, COUNT(*) 
                FROM feedback 
                WHERE timestamp >= ? 
                GROUP BY feedback_type
            ''', (start_time.isoformat(),))
            type_distribution = dict(cursor.fetchall())
            
            # 评分分布
            cursor.execute('''
                SELECT rating, COUNT(*) 
                FROM feedback 
                WHERE rating IS NOT NULL AND timestamp >= ? 
                GROUP BY rating
            ''', (start_time.isoformat(),))
            rating_distribution = dict(cursor.fetchall())
            
            # 算法反馈分布
            cursor.execute('''
                SELECT algorithm, COUNT(*) 
                FROM feedback 
                WHERE algorithm IS NOT NULL AND timestamp >= ? 
                GROUP BY algorithm
            ''', (start_time.isoformat(),))
            algorithm_distribution = dict(cursor.fetchall())
            
            # 负面反馈趋势
            cursor.execute('''
                SELECT DATE(timestamp), COUNT(*) 
                FROM feedback 
                WHERE feedback_type IN ('negative', 'dislike', 'not_interested') 
                AND timestamp >= ? 
                GROUP BY DATE(timestamp)
            ''', (start_time.isoformat(),))
            negative_trend = dict(cursor.fetchall())
            
            # 用户活跃度
            cursor.execute('''
                SELECT COUNT(DISTINCT user_id) 
                FROM feedback 
                WHERE timestamp >= ?
            ''', (start_time.isoformat(),))
            active_users = cursor.fetchone()[0]
            
            conn.close()
            
            return {
                'time_range': time_range,
                'total_feedback': total_feedback,
                'type_distribution': type_distribution,
                'rating_distribution': rating_distribution,
                'algorithm_distribution': algorithm_distribution,
                'negative_feedback_trend': negative_trend,
                'active_users': active_users,
                'algorithm_weights': self.algorithm_weights,
                'timestamp': datetime.now().isoformat()
            }
            
        except Exception as e:
            logging.error(f"获取反馈统计失败: {e}")
            return {}
    
    def generate_feedback_report(self, report_type: str = 'daily') -> Dict:
        """生成反馈报告"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 根据报告类型确定时间范围
            end_time = datetime.now()
            if report_type == 'daily':
                start_time = end_time - timedelta(days=1)
                title = '每日反馈报告'
            elif report_type == 'weekly':
                start_time = end_time - timedelta(days=7)
                title = '每周反馈报告'
            elif report_type == 'monthly':
                start_time = end_time - timedelta(days=30)
                title = '每月反馈报告'
            else:
                start_time = end_time - timedelta(days=7)
                title = '反馈报告'
            
            # 获取基础统计
            stats = self.get_feedback_stats(time_range=report_type)
            
            # 负面反馈分析
            cursor.execute('''
                SELECT product_id, COUNT(*) as negative_count
                FROM feedback 
                WHERE feedback_type IN ('negative', 'dislike', 'not_interested') 
                AND timestamp >= ?
                GROUP BY product_id
                ORDER BY negative_count DESC
                LIMIT 10
            ''', (start_time.isoformat(),))
            top_negative_products = cursor.fetchall()
            
            # 算法性能分析
            cursor.execute('''
                SELECT algorithm, 
                       AVG(CASE WHEN rating IS NOT NULL THEN rating ELSE NULL END) as avg_rating,
                       COUNT(*) as feedback_count
                FROM feedback 
                WHERE algorithm IS NOT NULL AND timestamp >= ?
                GROUP BY algorithm
            ''', (start_time.isoformat(),))
            algorithm_performance = cursor.fetchall()
            
            # 用户行为分析
            cursor.execute('''
                SELECT user_id, COUNT(*) as feedback_count
                FROM feedback 
                WHERE timestamp >= ?
                GROUP BY user_id
                ORDER BY feedback_count DESC
                LIMIT 10
            ''', (start_time.isoformat(),))
            top_active_users = cursor.fetchall()
            
            conn.close()
            
            # 生成报告
            report = {
                'title': title,
                'time_period': {
                    'start': start_time.isoformat(),
                    'end': end_time.isoformat()
                },
                'summary': stats,
                'detailed_analysis': {
                    'top_negative_products': top_negative_products,
                    'algorithm_performance': algorithm_performance,
                    'top_active_users': top_active_users
                },
                'recommendations': self._generate_recommendations(stats),
                'generated_at': datetime.now().isoformat()
            }
            
            return report
            
        except Exception as e:
            logging.error(f"生成反馈报告失败: {e}")
            return {'error': str(e)}
    
    def _generate_recommendations(self, stats: Dict) -> List[str]:
        """生成优化建议"""
        recommendations = []
        
        # 负面反馈率分析
        total_feedback = stats.get('total_feedback', 0)
        negative_feedback = sum([count for type_name, count in stats.get('type_distribution', {}).items() 
                                if type_name in ['negative', 'dislike', 'not_interested']])
        
        if total_feedback > 0:
            negative_rate = negative_feedback / total_feedback
            if negative_rate > 0.1:
                recommendations.append("负面反馈率较高，建议检查推荐算法准确性")
            elif negative_rate < 0.01:
                recommendations.append("负面反馈率较低，推荐算法表现良好")
        
        # 算法权重调整建议
        algorithm_distribution = stats.get('algorithm_distribution', {})
        if algorithm_distribution:
            total_algorithm_feedback = sum(algorithm_distribution.values())
            for algorithm, weight in self.algorithm_weights.items():
                algorithm_feedback = algorithm_distribution.get(algorithm, 0)
                if total_algorithm_feedback > 0:
                    feedback_ratio = algorithm_feedback / total_algorithm_feedback
                    if feedback_ratio > weight * 1.5:
                        recommendations.append(f"算法 {algorithm} 的反馈比例高于权重，考虑调整权重")
        
        # 用户活跃度建议
        active_users = stats.get('active_users', 0)
        if active_users < 10:
            recommendations.append("活跃用户较少，建议增加用户参与度")
        
        return recommendations
    
    def get_algorithm_weights(self) -> Dict[str, float]:
        """获取当前算法权重"""
        return self.algorithm_weights.copy()
    
    def adjust_algorithm_weights(self, new_weights: Dict[str, float], 
                               reason: str = "手动调整") -> bool:
        """调整算法权重"""
        try:
            # 验证权重
            total_weight = sum(new_weights.values())
            if abs(total_weight - 1.0) > 0.01:
                return False, "权重总和必须为1"
            
            # 更新权重
            self.algorithm_weights = new_weights.copy()
            
            # 记录调整历史
            self._record_weight_adjustment(new_weights, reason)
            
            logging.info(f"算法权重已调整: {new_weights}, 原因: {reason}")
            return True, "权重调整成功"
            
        except Exception as e:
            logging.error(f"调整算法权重失败: {e}")
            return False, f"权重调整失败: {str(e)}"
    
    def _record_weight_adjustment(self, weights: Dict[str, float], reason: str):
        """记录权重调整历史"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            cursor.execute('''
                INSERT INTO weight_adjustment_history 
                (timestamp, algorithm_weights, adjustment_reason, performance_metrics)
                VALUES (?, ?, ?, ?)
            ''', (
                datetime.now().isoformat(),
                json.dumps(weights),
                reason,
                json.dumps(self._get_performance_metrics())
            ))
            
            conn.commit()
            conn.close()
            
            # 添加到内存历史
            self.weight_adjustment_history.append({
                'timestamp': datetime.now().isoformat(),
                'weights': weights,
                'reason': reason
            })
            
        except Exception as e:
            logging.error(f"记录权重调整历史失败: {e}")
    
    def _get_performance_metrics(self) -> Dict:
        """获取性能指标"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            # 获取最近7天的反馈数据
            start_time = (datetime.now() - timedelta(days=7)).isoformat()
            
            cursor.execute('''
                SELECT algorithm, 
                       AVG(CASE WHEN rating IS NOT NULL THEN rating ELSE NULL END) as avg_rating,
                       COUNT(*) as feedback_count
                FROM feedback 
                WHERE algorithm IS NOT NULL AND timestamp >= ?
                GROUP BY algorithm
            ''', (start_time,))
            
            algorithm_metrics = {}
            for row in cursor.fetchall():
                algorithm, avg_rating, feedback_count = row
                algorithm_metrics[algorithm] = {
                    'avg_rating': avg_rating or 0,
                    'feedback_count': feedback_count
                }
            
            conn.close()
            return algorithm_metrics
            
        except Exception as e:
            logging.error(f"获取性能指标失败: {e}")
            return {}
    
    def _analyze_feedback_for_weight_adjustment(self):
        """分析反馈数据以调整权重"""
        try:
            # 获取最近反馈数据
            recent_feedback = self._get_recent_feedback(hours=24)
            
            if len(recent_feedback) < 50:  # 样本量不足
                return
            
            # 分析算法性能
            algorithm_performance = self._calculate_algorithm_performance(recent_feedback)
            
            # 根据性能调整权重
            new_weights = self._calculate_new_weights(algorithm_performance)
            
            if new_weights:
                success, message = self.adjust_algorithm_weights(
                    new_weights, 
                    "基于反馈数据的自动优化"
                )
                if success:
                    logging.info(f"自动调整算法权重: {new_weights}")
                    
        except Exception as e:
            logging.error(f"分析反馈数据失败: {e}")
    
    def _get_recent_feedback(self, hours: int = 24) -> List[Dict]:
        """获取最近反馈数据"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            start_time = (datetime.now() - timedelta(hours=hours)).isoformat()
            
            cursor.execute('''
                SELECT user_id, product_id, feedback_type, rating, algorithm
                FROM feedback 
                WHERE timestamp >= ? AND algorithm IS NOT NULL
            ''', (start_time,))
            
            feedback_data = []
            for row in cursor.fetchall():
                user_id, product_id, feedback_type, rating, algorithm = row
                feedback_data.append({
                    'user_id': user_id,
                    'product_id': product_id,
                    'feedback_type': feedback_type,
                    'rating': rating,
                    'algorithm': algorithm
                })
            
            conn.close()
            return feedback_data
            
        except Exception as e:
            logging.error(f"获取最近反馈数据失败: {e}")
            return []
    
    def _calculate_algorithm_performance(self, feedback_data: List[Dict]) -> Dict[str, float]:
        """计算算法性能得分"""
        algorithm_scores = defaultdict(list)
        
        for feedback in feedback_data:
            algorithm = feedback['algorithm']
            feedback_type = feedback['feedback_type']
            rating = feedback['rating']
            
            # 根据反馈类型和评分计算得分
            if rating is not None:
                score = rating / 5.0  # 归一化到0-1
            elif feedback_type in ['positive', 'like', 'interested']:
                score = 1.0
            elif feedback_type in ['negative', 'dislike', 'not_interested']:
                score = 0.0
            else:
                score = 0.5  # 中性反馈
            
            algorithm_scores[algorithm].append(score)
        
        # 计算平均得分
        performance = {}
        for algorithm, scores in algorithm_scores.items():
            if scores:
                performance[algorithm] = np.mean(scores)
            else:
                performance[algorithm] = 0.5  # 默认得分
        
        return performance
    
    def _calculate_new_weights(self, performance: Dict[str, float]) -> Dict[str, float]:
        # 确保所有算法都有性能得分
        for algorithm in self.algorithm_weights:
            if algorithm not in performance:
                performance[algorithm] = 0.5  # 默认性能得分
        
        # 基于性能得分计算新权重
        total_performance = sum(performance.values())
        if total_performance == 0:
            return self.algorithm_weights.copy()
        
        new_weights = {}
        for algorithm, perf_score in performance.items():
            new_weights[algorithm] = perf_score / total_performance
        
        # 平滑调整，避免剧烈变化
        smoothing_factor = 0.1
        final_weights = {}
        for algorithm in self.algorithm_weights:
            current_weight = self.algorithm_weights[algorithm]
            target_weight = new_weights.get(algorithm, current_weight)
            final_weights[algorithm] = (1 - smoothing_factor) * current_weight + smoothing_factor * target_weight
        
        # 归一化
        total = sum(final_weights.values())
        if total > 0:
            final_weights = {k: v/total for k, v in final_weights.items()}
        
        return final_weights
    
    def _start_weight_adjustment_thread(self):
        def weight_adjustment_loop():
            while True:
                try:
                    self._analyze_feedback_for_weight_adjustment()
                    time.sleep(3600)  # 每小时检查一次
                except Exception as e:
                    logging.error(f"权重调整线程错误: {e}")
                    time.sleep(300)  # 出错后等待5分钟
        
        thread = threading.Thread(target=weight_adjustment_loop, daemon=True)
        thread.start()

# 全局实例
feedback_manager = EnhancedFeedbackManager()

# API路由
@app.route('/')
def index():
    return jsonify({
        'service': 'Enhanced User Feedback Service',
        'version': '2.0',
        'status': 'running',
        'timestamp': datetime.now().isoformat()
    })

@app.route('/api/feedback', methods=['POST'])
def submit_feedback():
    try:
        feedback_data = request.get_json()
        
        if not feedback_data:
            return jsonify({'error': '请求体为空'}), 400
        
        success, message = feedback_manager.record_feedback(feedback_data)
        
        if success:
            return jsonify({
                'message': message,
                'current_weights': feedback_manager.get_algorithm_weights()
            }), 200
        else:
            return jsonify({'error': message}), 400
            
    except Exception as e:
        logging.error(f"处理反馈提交失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/feedback/batch', methods=['POST'])
def batch_submit_feedback():
    try:
        feedback_list = request.get_json()
        
        if not isinstance(feedback_list, list):
            return jsonify({'error': '请求体必须是反馈列表'}), 400
        
        results = feedback_manager.batch_record_feedback(feedback_list)
        
        return jsonify({
            'results': results,
            'current_weights': feedback_manager.get_algorithm_weights()
        }), 200
        
    except Exception as e:
        logging.error(f"处理批量反馈提交失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/feedback/stats')
def get_feedback_stats():
    try:
        time_range = request.args.get('time_range', '7d')
        stats = feedback_manager.get_feedback_stats(time_range)
        
        return jsonify(stats), 200
        
    except Exception as e:
        logging.error(f"获取反馈统计失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/feedback/report')
def generate_feedback_report():
    try:
        report_type = request.args.get('type', 'daily')
        report = feedback_manager.generate_feedback_report(report_type)
        
        return jsonify(report), 200
        
    except Exception as e:
        logging.error(f"生成反馈报告失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/algorithm/weights', methods=['GET'])
def get_algorithm_weights():
    try:
        weights = feedback_manager.get_algorithm_weights()
        
        return jsonify({
            'weights': weights,
            'timestamp': datetime.now().isoformat()
        }), 200
        
    except Exception as e:
        logging.error(f"获取算法权重失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

@app.route('/api/algorithm/weights', methods=['POST'])
def adjust_algorithm_weights():
    try:
        data = request.get_json()
        
        if not data or 'weights' not in data:
            return jsonify({'error': '缺少权重数据'}), 400
        
        new_weights = data['weights']
        reason = data.get('reason', '手动调整')
        
        success, message = feedback_manager.adjust_algorithm_weights(new_weights, reason)
        
        if success:
            return jsonify({
                'message': message,
                'new_weights': feedback_manager.get_algorithm_weights()
            }), 200
        else:
            return jsonify({'error': message}), 400
            
    except Exception as e:
        logging.error(f"调整算法权重失败: {e}")
        return jsonify({'error': '服务器内部错误'}), 500

if __name__ == '__main__':
    logging.info("启动增强版用户反馈服务...")
    app.run(host='0.0.0.0', port=5001, debug=True)