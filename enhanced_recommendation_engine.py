#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import sqlite3
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Tuple
import logging
from dataclasses import dataclass
import threading
import time
import random

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

@dataclass
class RecommendationRequest:
    user_id: str
    algorithm: str = 'hybrid'
    num_recommendations: int = 10
    context: Dict = None
    real_time_weight: float = 0.3

@dataclass
class RecommendationResult:
    user_id: str
    recommendations: List[Dict]
    algorithm: str
    score: float
    timestamp: str
    explanation: str = ""

class EnhancedRecommendationEngine:
    
    def __init__(self, db_path: str = "dashboard/data/dashboard.db"):
        self.db_path = db_path
        self.conn = None
        self.algorithm_weights = {
            'collaborative_filtering': 0.4,
            'content_based': 0.3,
            'hybrid': 0.2,
            'real_time': 0.1
        }
        self.user_behavior_cache = {}
        self.product_features_cache = {}
        self.similarity_matrix = {}
        self.load_data()
        
    def load_data(self):
        try:
            self.conn = sqlite3.connect(self.db_path)
            self.users_df = pd.read_sql_query("SELECT * FROM users", self.conn)
            logger.info(f"加载了 {len(self.users_df)} 个用户数据")
            
            self.products_df = pd.read_sql_query("SELECT * FROM products", self.conn)
            logger.info(f"加载了 {len(self.products_df)} 个商品数据")
            
            self.behaviors_df = pd.read_sql_query("SELECT * FROM behaviors", self.conn)
            logger.info(f"加载了 {len(self.behaviors_df)} 条行为数据")
            
            self.ratings_df = pd.read_sql_query("SELECT * FROM ratings", self.conn)
            logger.info(f"加载了 {len(self.ratings_df)} 条评分数据")
            
            self.recommendations_df = pd.read_sql_query("SELECT * FROM recommendations", self.conn)
            logger.info(f"加载了 {len(self.recommendations_df)} 条推荐数据")
            
            self.ab_test_df = pd.read_sql_query("SELECT * FROM ab_test_results", self.conn)
            logger.info(f"加载了 {len(self.ab_test_df)} 条A/B测试数据")
            
            self.feedback_df = pd.read_sql_query("SELECT * FROM user_feedback", self.conn)
            logger.info(f"加载了 {len(self.feedback_df)} 条用户反馈数据")
            
            self.preprocess_data()
            
        except Exception as e:
            logger.error(f"数据加载失败: {e}")
            self.generate_demo_data()
    
    def preprocess_data(self):
        self.behaviors_df['timestamp'] = pd.to_datetime(self.behaviors_df['timestamp'])
        self.behaviors_df['timestamp'] = pd.to_datetime(self.behaviors_df['timestamp'])
        self.ratings_df['timestamp'] = pd.to_datetime(self.ratings_df['timestamp'])
        self.recommendations_df['timestamp'] = pd.to_datetime(self.recommendations_df['timestamp'])
        self.ab_test_df['date'] = pd.to_datetime(self.ab_test_df['date'])
        self.feedback_df['timestamp'] = pd.to_datetime(self.feedback_df['timestamp'])
        
        self.build_user_item_matrix()
        self.build_item_similarity_matrix()
        self.build_user_profiles()
        
        logger.info("数据预处理完成")
    
    def build_user_item_matrix(self):
        self.user_item_matrix = self.ratings_df.pivot_table(
            index='user_id', 
            columns='product_id', 
            values='rating',
            fill_value=0
        )
        self.user_item_matrix = self.ratings_df.pivot_table(
            index='user_id', 
            columns='product_id', 
            values='rating',
            fill_value=0
        )
        logger.info(f"用户-商品矩阵: {self.user_item_matrix.shape}")
    
    def build_item_similarity_matrix(self):
        from sklearn.metrics.pairwise import cosine_similarity
        
        item_matrix = self.user_item_matrix.T
        self.item_similarity = cosine_similarity(item_matrix)
        
        self.item_similarity_df = pd.DataFrame(
            self.item_similarity,
            index=item_matrix.index,
            columns=item_matrix.index
        )
        from sklearn.metrics.pairwise import cosine_similarity
        
        item_matrix = self.user_item_matrix.T
        self.item_similarity = cosine_similarity(item_matrix)
        
        # 转换为DataFrame便于查询
        self.item_similarity_df = pd.DataFrame(
            self.item_similarity,
            index=item_matrix.index,
            columns=item_matrix.index
        )
        logger.info(f"商品相似度矩阵: {self.item_similarity_df.shape}")
    
    def build_user_profiles(self):
        self.user_profiles = {}
        
        for user_id in self.users_df['user_id']:
            user_behaviors = self.behaviors_df[self.behaviors_df['user_id'] == user_id]
            user_ratings = self.ratings_df[self.ratings_df['user_id'] == user_id]
            user_behaviors = self.behaviors_df[self.behaviors_df['user_id'] == user_id]
            user_ratings = self.ratings_df[self.ratings_df['user_id'] == user_id]
            
            preferences = {}
            if len(user_ratings) > 0:
                avg_ratings = user_ratings.groupby('product_id')['rating'].mean()
                top_products = avg_ratings.nlargest(10).index.tolist()
                
                top_categories = self.products_df[
                    self.products_df['product_id'].isin(top_products)
                ]['category_id'].value_counts()
                
                preferences['top_categories'] = top_categories.to_dict()
                preferences['avg_rating'] = user_ratings['rating'].mean()
            
            if len(user_behaviors) > 0:
                behavior_counts = user_behaviors['behavior_type'].value_counts()
                preferences['behavior_pattern'] = behavior_counts.to_dict()
                
                user_behaviors['hour'] = user_behaviors['timestamp'].dt.hour
                hour_counts = user_behaviors['hour'].value_counts()
                preferences['active_hours'] = hour_counts.to_dict()
            
            self.user_profiles[user_id] = preferences
    
    def collaborative_filtering(self, user_id: str, num_recs: int = 10) -> List[Dict]:
        try:
            if user_id not in self.user_item_matrix.index:
                return []
            
            user_ratings = self.user_item_matrix.loc[user_id]
            rated_items = user_ratings[user_ratings > 0].index.tolist()
            user_ratings = self.user_item_matrix.loc[user_id]
            rated_items = user_ratings[user_ratings > 0].index.tolist()
            
            # 找到相似用户（基于评分模式）
            user_similarities = self.user_item_matrix.corrwith(user_ratings)
            similar_users = user_similarities.sort_values(ascending=False).head(20)
            
            recommendations = []
            
            # 基于相似用户推荐
            for similar_user, similarity in similar_users.items():
                if similar_user == user_id or similarity < 0.1:
                    continue
                
                # 获取相似用户的评分
                similar_user_ratings = self.user_item_matrix.loc[similar_user]
                
                # 找到相似用户喜欢但目标用户未评分的商品
                for product_id, rating in similar_user_ratings.items():
                    if rating > 3.5 and product_id not in rated_items:
                        product_info = self.products_df[
                            self.products_df['product_id'] == product_id
                        ].iloc[0]
                        
                        recommendations.append({
                            'product_id': product_id,
                            'product_name': product_info['product_name'],
                            'score': rating * similarity,
                            'reason': f'基于相似用户 {similar_user} 的评分 {rating}',
                            'category': product_info['category_id'],
                            'price': product_info['price']
                        })
            
            # 按分数排序并返回前N个
            recommendations.sort(key=lambda x: x['score'], reverse=True)
            return recommendations[:num_recs]
            
        except Exception as e:
            logger.error(f"协同过滤推荐失败: {e}")
            return []
    
    def content_based_filtering(self, user_id: str, num_recs: int = 10) -> List[Dict]:
        """基于内容的推荐"""
        try:
            user_profile = self.user_profiles.get(user_id, {})
            top_categories = user_profile.get('top_categories', {})
            
            if not top_categories:
                # 如果没有用户历史，返回热门商品
                return self.get_popular_products(num_recs)
            
            recommendations = []
            
            # 获取用户评分最高的分类
            preferred_categories = sorted(top_categories.items(), key=lambda x: x[1], reverse=True)[:3]
            
            for category_id, _ in preferred_categories:
                # 在该分类中找到高评分商品
                category_products = self.products_df[
                    self.products_df['category_id'] == category_id
                ].sort_values(['rating', 'popularity_score'], ascending=False)
                
                for _, product in category_products.head(num_recs // len(preferred_categories)).iterrows():
                    # 计算推荐分数
                    score = (product['rating'] / 5.0) * 0.6 + (product['popularity_score'] / 100.0) * 0.4
                    
                    recommendations.append({
                        'product_id': product['product_id'],
                        'product_name': product['product_name'],
                        'score': round(score, 3),
                        'reason': f'基于您偏好的 {category_id} 分类',
                        'category': product['category_id'],
                        'price': product['price']
                    })
            
            return recommendations[:num_recs]
            
        except Exception as e:
            logger.error(f"基于内容推荐失败: {e}")
            return []
    
    def hybrid_recommendation(self, user_id: str, num_recs: int = 10) -> List[Dict]:
        """混合推荐"""
        try:
            # 获取协同过滤结果
            cf_results = self.collaborative_filtering(user_id, num_recs * 2)
            
            # 获取基于内容的结果
            cb_results = self.content_based_filtering(user_id, num_recs * 2)
            
            # 合并结果并重新评分
            combined_results = {}
            
            # 添加协同过滤结果
            for item in cf_results:
                product_id = item['product_id']
                combined_results[product_id] = {
                    'product_id': product_id,
                    'product_name': item['product_name'],
                    'cf_score': item['score'],
                    'cb_score': 0,
                    'category': item['category'],
                    'price': item['price']
                }
            
            # 添加基于内容结果
            for item in cb_results:
                product_id = item['product_id']
                if product_id in combined_results:
                    combined_results[product_id]['cb_score'] = item['score']
                else:
                    combined_results[product_id] = {
                        'product_id': product_id,
                        'product_name': item['product_name'],
                        'cf_score': 0,
                        'cb_score': item['score'],
                        'category': item['category'],
                        'price': item['price']
                    }
            
            # 计算混合分数
            final_results = []
            for product_id, scores in combined_results.items():
                # 加权混合分数
                hybrid_score = scores['cf_score'] * 0.6 + scores['cb_score'] * 0.4
                
                final_results.append({
                    'product_id': product_id,
                    'product_name': scores['product_name'],
                    'score': round(hybrid_score, 3),
                    'reason': f'混合推荐 (CF: {scores["cf_score"]:.3f}, CB: {scores["cb_score"]:.3f})',
                    'category': scores['category'],
                    'price': scores['price']
                })
            
            # 排序并返回
            final_results.sort(key=lambda x: x['score'], reverse=True)
            return final_results[:num_recs]
            
        except Exception as e:
            logger.error(f"混合推荐失败: {e}")
            return []
    
    def real_time_recommendation(self, user_id: str, num_recs: int = 10) -> List[Dict]:
        """实时推荐"""
        try:
            # 获取用户最近的行为
            recent_behaviors = self.behaviors_df[
                self.behaviors_df['user_id'] == user_id
            ].sort_values('timestamp', ascending=False).head(20)
            
            if len(recent_behaviors) == 0:
                return self.get_popular_products(num_recs)
            
            # 分析最近行为模式
            recent_products = recent_behaviors['product_id'].tolist()
            behavior_weights = {'view': 1, 'click': 2, 'add_to_cart': 3, 'purchase': 5, 'favorite': 4}
            
            # 计算商品权重
            product_weights = {}
            for _, behavior in recent_behaviors.iterrows():
                product_id = behavior['product_id']
                behavior_type = behavior['behavior_type']
                
                if product_id not in product_weights:
                    product_weights[product_id] = 0
                
                # 时间衰减权重（越近的行为权重越高）
                time_weight = 1.0 / (1 + (datetime.now() - behavior['timestamp']).days)
                behavior_weight = behavior_weights.get(behavior_type, 1)
                
                product_weights[product_id] += behavior_weight * time_weight
            
            recommendations = []
            
            # 基于最近行为推荐相似商品
            for product_id, weight in product_weights.items():
                # 找到相似商品
                if product_id in self.item_similarity_df.index:
                    similar_items = self.item_similarity_df[product_id].sort_values(ascending=False).head(10)
                    
                    for similar_product_id, similarity in similar_items.items():
                        if similar_product_id == product_id or similarity < 0.3:
                            continue
                        
                        # 获取商品信息
                        product_info = self.products_df[
                            self.products_df['product_id'] == similar_product_id
                        ].iloc[0]
                        
                        # 计算实时推荐分数
                        real_time_score = weight * similarity * 0.8
                        
                        recommendations.append({
                            'product_id': similar_product_id,
                            'product_name': product_info['product_name'],
                            'score': round(real_time_score, 3),
                            'reason': f'基于您最近对 {product_id} 的行为 (权重: {weight:.2f})',
                            'category': product_info['category_id'],
                            'price': product_info['price']
                        })
            
            # 去重并排序
            seen_products = set()
            unique_recommendations = []
            for rec in recommendations:
                if rec['product_id'] not in seen_products:
                    seen_products.add(rec['product_id'])
                    unique_recommendations.append(rec)
            
            unique_recommendations.sort(key=lambda x: x['score'], reverse=True)
            return unique_recommendations[:num_recs]
            
        except Exception as e:
            logger.error(f"实时推荐失败: {e}")
            return []
    
    def get_popular_products(self, num_recs: int = 10) -> List[Dict]:
        """获取热门商品"""
        try:
            # 基于销量和评分选择热门商品
            popular_products = self.products_df.sort_values(
                ['popularity_score', 'rating'], 
                ascending=False
            ).head(num_recs)
            
            recommendations = []
            for _, product in popular_products.iterrows():
                recommendations.append({
                    'product_id': product['product_id'],
                    'product_name': product['product_name'],
                    'score': round(product['popularity_score'] / 100.0, 3),
                    'reason': '热门商品推荐',
                    'category': product['category_id'],
                    'price': product['price']
                })
            
            return recommendations
            
        except Exception as e:
            logger.error(f"获取热门商品失败: {e}")
            return []
    
    def get_recommendations(self, request: RecommendationRequest) -> RecommendationResult:
        """获取推荐结果"""
        try:
            user_id = request.user_id
            algorithm = request.algorithm
            num_recs = request.num_recommendations
            
            logger.info(f"为用户 {user_id} 生成推荐，算法: {algorithm}, 数量: {num_recs}")
            
            # 根据算法选择推荐方法
            if algorithm == 'collaborative_filtering':
                recommendations = self.collaborative_filtering(user_id, num_recs)
            elif algorithm == 'content_based':
                recommendations = self.content_based_filtering(user_id, num_recs)
            elif algorithm == 'hybrid':
                recommendations = self.hybrid_recommendation(user_id, num_recs)
            elif algorithm == 'real_time':
                recommendations = self.real_time_recommendation(user_id, num_recs)
            else:
                # 默认使用混合推荐
                recommendations = self.hybrid_recommendation(user_id, num_recs)
            
            # 计算整体推荐分数
            avg_score = np.mean([r['score'] for r in recommendations]) if recommendations else 0
            
            result = RecommendationResult(
                user_id=user_id,
                recommendations=recommendations,
                algorithm=algorithm,
                score=round(avg_score, 3),
                timestamp=datetime.now().isoformat(),
                explanation=f"使用 {algorithm} 算法生成 {len(recommendations)} 个推荐"
            )
            
            logger.info(f"推荐生成完成，用户: {user_id}, 推荐数量: {len(recommendations)}, 平均分数: {avg_score:.3f}")
            
            return result
            
        except Exception as e:
            logger.error(f"推荐生成失败: {e}")
            return RecommendationResult(
                user_id=request.user_id,
                recommendations=[],
                algorithm=request.algorithm,
                score=0,
                timestamp=datetime.now().isoformat(),
                explanation=f"推荐生成失败: {str(e)}"
            )
    
    def update_algorithm_weights(self, weights: Dict[str, float]):
        total_weight = sum(weights.values())
        if abs(total_weight - 1.0) > 0.01:  # 允许1%的误差
            raise ValueError(f"权重总和必须为1.0，当前为 {total_weight}")
        
        self.algorithm_weights.update(weights)
        logger.info(f"算法权重已更新: {self.algorithm_weights}")
    
    def get_algorithm_performance(self) -> Dict:
        try:
            # 基于A/B测试结果和用户反馈计算性能
            performance = {}
            
            for algorithm in self.algorithm_weights.keys():
                # 获取该算法的A/B测试结果
                algo_ab_results = self.ab_test_df[
                    self.ab_test_df['variant'] == algorithm
                ] if 'variant' in self.ab_test_df.columns else pd.DataFrame()
                
                if len(algo_ab_results) > 0:
                    avg_ctr = algo_ab_results['ctr'].mean()
                    avg_conversion = algo_ab_results['conversion_rate'].mean()
                    avg_gmv = algo_ab_results['gmv'].mean()
                else:
                    # 使用默认值
                    avg_ctr = 0.025
                    avg_conversion = 0.003
                    avg_gmv = 10000
                
                # 获取用户反馈
                algo_feedback = self.feedback_df[
                    self.feedback_df['algorithm'] == algorithm
                ] if 'algorithm' in self.feedback_df.columns else pd.DataFrame()
                
                if len(algo_feedback) > 0:
                    avg_rating = algo_feedback['rating'].mean()
                    feedback_count = len(algo_feedback)
                else:
                    avg_rating = 3.5
                    feedback_count = 0
                
                performance[algorithm] = {
                    'avg_ctr': round(avg_ctr, 4),
                    'avg_conversion_rate': round(avg_conversion, 4),
                    'avg_gmv': round(avg_gmv, 2),
                    'avg_rating': round(avg_rating, 2),
                    'feedback_count': feedback_count,
                    'weight': self.algorithm_weights[algorithm]
                }
            
            return performance
            
        except Exception as e:
            logger.error(f"获取算法性能失败: {e}")
            return {}
    
    def generate_demo_data(self):
        logger.info("生成演示数据...")
        
        # 生成基础数据
        num_users = 100
        num_products = 50
        
        # 用户数据
        users = []
        for i in range(num_users):
            users.append({
                'user_id': f'user_{i+1:03d}',
                'username': f'user_{i+1}',
                'age': random.randint(18, 65),
                'gender': random.choice(['male', 'female']),
                'location': 'Beijing',
                'vip_level': random.randint(0, 3),
                'total_spent': random.uniform(0, 1000),
                'purchase_count': random.randint(0, 10),
                'behavior_pattern': 'browsing',
                'preferred_categories': json.dumps(['category_1', 'category_2'])
            })
        
        # 商品数据
        products = []
        for i in range(num_products):
            products.append({
                'product_id': f'product_{i+1:03d}',
                'product_name': f'Product {i+1}',
                'category_id': f'category_{random.randint(1, 5)}',
                'brand': 'Brand',
                'price': round(random.uniform(10, 200), 2),
                'rating': round(random.uniform(3.0, 5.0), 1),
                'review_count': random.randint(10, 100),
                'stock_quantity': random.randint(0, 100),
                'popularity_score': random.randint(50, 90),
                'creation_date': datetime.now().isoformat(),
                'features': json.dumps(['new', 'hot'])
            })
        
        # 评分数据
        ratings = []
        for i in range(num_users * 5):  # 每个用户平均5个评分
            ratings.append({
                'user_id': f'user_{random.randint(1, num_users):03d}',
                'product_id': f'product_{random.randint(1, num_products):03d}',
                'rating': round(random.uniform(3.0, 5.0), 1),
                'timestamp': datetime.now().isoformat(),
                'review_text': 'Good product',
                'helpful_votes': random.randint(0, 5)
            })
        
        # 创建DataFrame
        self.users_df = pd.DataFrame(users)
        self.products_df = pd.DataFrame(products)
        self.ratings_df = pd.DataFrame(ratings)
        self.behaviors_df = pd.DataFrame()
        self.recommendations_df = pd.DataFrame()
        self.ab_test_df = pd.DataFrame()
        self.feedback_df = pd.DataFrame()
        
        # 预处理
        self.preprocess_data()
        
        logger.info("演示数据生成完成")

# 全局推荐引擎实例
recommendation_engine = None

def get_recommendation_engine() -> EnhancedRecommendationEngine:
    global recommendation_engine
    if recommendation_engine is None:
        recommendation_engine = EnhancedRecommendationEngine()
    return recommendation_engine

if __name__ == "__main__":
    # 测试推荐引擎
    engine = get_recommendation_engine()
    
    # 测试推荐请求
    test_request = RecommendationRequest(
        user_id="user_001",
        algorithm="hybrid",
        num_recommendations=5
    )
    
    result = engine.get_recommendations(test_request)
    
    print(f"推荐结果:")
    print(f"用户: {result.user_id}")
    print(f"算法: {result.algorithm}")
    print(f"分数: {result.score}")
    print(f"推荐数量: {len(result.recommendations)}")
    
    for i, rec in enumerate(result.recommendations, 1):
        print(f"{i}. {rec['product_name']} (分数: {rec['score']}) - {rec['reason']}")
    
    # 测试算法性能
    performance = engine.get_algorithm_performance()
    print(f"\n算法性能:")
    for algo, metrics in performance.items():
        print(f"{algo}: CTR={metrics['avg_ctr']}, 转化率={metrics['avg_conversion_rate']}, 评分={metrics['avg_rating']}")