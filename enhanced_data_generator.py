#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import json
import random
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sqlite3
import os
from typing import Dict, List, Optional
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class EnhancedDataGenerator:
    
    def __init__(self):
        self.users = []
        self.products = []
        self.categories = []
        self.behaviors = []
        self.recommendations = []
        self.feedbacks = []
        
        self.num_users = 1000
        self.num_products = 500
        self.num_categories = 8
        self.behavior_days = 30
        self.daily_behavior_rate = 0.1
        
        self.behavior_weights = {
            'view': 0.45,
            'click': 0.30,
            'add_to_cart': 0.15,
            'purchase': 0.08,
            'favorite': 0.02
        }
        
        self.algorithms = [
            'collaborative_filtering',
            'content_based', 
            'hybrid',
            'real_time'
        ]
        
        self.user_patterns = {
            'browsing': 0.4,
            'shopping': 0.3,
            'researching': 0.2,
            'impulsive': 0.1
        }
        
        self.price_ranges = [
            (10, 50, 0.3),
            (50, 150, 0.4),
            (150, 500, 0.25),
            (500, 1000, 0.05)
        ]
        
        self.rating_distribution = [
            (5.0, 0.15),
            (4.5, 0.25),
            (4.0, 0.30),
            (3.5, 0.20),
            (3.0, 0.10)
        ]
    
    def generate_categories(self) -> List[Dict]:
        category_names = [
            'Electronics', 'Clothing', 'Books', 'Home & Garden', 'Sports',
            'Beauty & Health', 'Food & Beverage', 'Toys & Games'
        ]
        
        categories = []
        for i, name in enumerate(category_names[:self.num_categories]):
            categories.append({
                'category_id': f'category_{i+1:03d}',
                'category_name': name,
                'parent_category': 'root',
                'level': 1,
                'popularity_score': random.randint(60, 95),
                'commission_rate': random.uniform(0.02, 0.15)
            })
        
        return categories
    
    def generate_users(self) -> List[Dict]:
        users = []
        pattern_features = {
            'browsing': {'session_length': (5, 15), 'purchase_rate': 0.02},
            'shopping': {'session_length': (10, 25), 'purchase_rate': 0.15},
            'researching': {'session_length': (15, 40), 'purchase_rate': 0.08},
            'impulsive': {'session_length': (3, 8), 'purchase_rate': 0.25}
        }
        
        for i in range(self.num_users):
            user_id = f'user_{i+1:04d}'
            
            # 随机选择用户行为模式
            pattern = random.choices(
                list(self.user_patterns.keys()),
                weights=list(self.user_patterns.values())
            )[0]
            
            # 基础用户信息
            user = {
                'user_id': user_id,
                'username': f'user_{i+1}',
                'email': f'user_{i+1}@example.com',
                'age': random.randint(18, 65),
                'gender': random.choice(['male', 'female']),
                'location': random.choice(['Beijing', 'Shanghai', 'Guangzhou', 'Shenzhen', 'Hangzhou']),
                'registration_date': (datetime.now() - timedelta(days=random.randint(1, 365))).isoformat(),
                'vip_level': random.choices([0, 1, 2, 3], weights=[0.6, 0.25, 0.1, 0.05])[0],
                'total_spent': random.uniform(0, 5000),
                'purchase_count': random.randint(0, 50),
                'behavior_pattern': pattern,
                'preferred_categories': random.sample([c['category_id'] for c in self.categories], k=random.randint(1, 4))
            }
            
            users.append(user)
        
        return users
    
    def generate_products(self) -> List[Dict]:
        products = []
        
        brand_names = ['Apple', 'Samsung', 'Nike', 'Adidas', 'Sony', 'Canon', 'Dell', 'HP', 'Lenovo', 'Xiaomi']
        
        for i in range(self.num_products):
            product_id = f'product_{i+1:04d}'
            
            price_range = random.choices(
                self.price_ranges,
                weights=[r[2] for r in self.price_ranges]
            )[0]
            
            rating_base, rating_prob = random.choices(
                self.rating_distribution,
                weights=[r[1] for r in self.rating_distribution]
            )[0]
            
            rating = max(1.0, min(5.0, rating_base + random.uniform(-0.3, 0.3)))
            
            product = {
                'product_id': product_id,
                'product_name': f'Product {i+1}',
                'category_id': random.choice([c['category_id'] for c in self.categories]),
                'brand': random.choice(brand_names),
                'price': round(random.uniform(price_range[0], price_range[1]), 2),
                'rating': round(rating, 1),
                'review_count': random.randint(10, 1000),
                'stock_quantity': random.randint(0, 1000),
                'popularity_score': random.randint(40, 95),
                'creation_date': (datetime.now() - timedelta(days=random.randint(1, 180))).isoformat(),
                'features': random.sample(['new', 'hot', 'sale', 'limited', 'exclusive'], k=random.randint(0, 3))
            }
            
            products.append(product)
        
        return products
    
    def generate_user_behaviors(self) -> List[Dict]:
        behaviors = []
        
        start_date = datetime.now() - timedelta(days=self.behavior_days)
        
        for day in range(self.behavior_days):
            current_date = start_date + timedelta(days=day)
            daily_active_users = int(self.num_users * self.daily_behavior_rate)
            active_users = random.sample(self.users, k=daily_active_users)
            
            for user in active_users:
                # 根据用户行为模式确定行为数量
                pattern = user['behavior_pattern']
                pattern_features = {
                    'browsing': {'behaviors': (3, 8)},
                    'shopping': {'behaviors': (5, 15)},
                    'researching': {'behaviors': (8, 20)},
                    'impulsive': {'behaviors': (2, 6)}
                }
                
                behavior_count = random.randint(*pattern_features[pattern]['behaviors'])
                session_products = random.sample(self.products, k=min(behavior_count * 2, len(self.products)))
                
                session_id = f"session_{user['user_id']}_{current_date.strftime('%Y%m%d')}_{random.randint(1000, 9999)}"
                
                for i in range(behavior_count):
                    if i >= len(session_products):
                        break
                    
                    product = session_products[i]
                    behavior_type = random.choices(
                        list(self.behavior_weights.keys()),
                        weights=list(self.behavior_weights.values())
                    )[0]
                    
                    # 生成行为时间（在当天内随机分布）
                    behavior_time = current_date + timedelta(
                        hours=random.randint(8, 22),
                        minutes=random.randint(0, 59),
                        seconds=random.randint(0, 59)
                    )
                    
                    behavior = {
                        'user_id': user['user_id'],
                        'product_id': product['product_id'],
                        'behavior_type': behavior_type,
                        'timestamp': behavior_time.isoformat(),
                        'session_id': session_id,
                        'page_position': random.randint(1, 10),
                        'duration': random.randint(5, 300),
                        'source': random.choice(['homepage', 'search', 'recommendation', 'category', 'direct']),
                        'device': random.choice(['mobile', 'desktop', 'tablet']),
                        'location': user['location']
                    }
                    
                    behaviors.append(behavior)
        
        return behaviors
    
    def generate_ratings(self) -> List[Dict]:
        """生成评分数据（基于购买行为）"""
        ratings = []
        
        # 从购买行为中提取评分
        purchase_behaviors = [b for b in self.behaviors if b['behavior_type'] == 'purchase']
        
        for behavior in purchase_behaviors:
            # 根据商品实际评分生成用户评分（添加一些噪声）
            product = next(p for p in self.products if p['product_id'] == behavior['product_id'])
            base_rating = product['rating']
            
            # 添加用户偏好噪声
            user_noise = random.uniform(-0.5, 0.5)
            user_rating = max(1.0, min(5.0, base_rating + user_noise))
            
            rating = {
                'user_id': behavior['user_id'],
                'product_id': behavior['product_id'],
                'rating': round(user_rating, 1),
                'timestamp': behavior['timestamp'],
                'review_text': self.generate_review_text(user_rating),
                'helpful_votes': random.randint(0, 20)
            }
            
            ratings.append(rating)
        
        return ratings
    
    def generate_review_text(self, rating: float) -> str:
        """生成评价文本"""
        positive_reviews = [
            "Great product! Highly recommended.",
            "Excellent quality and fast delivery.",
            "Very satisfied with this purchase.",
            "Good value for money.",
            "Exactly what I was looking for."
        ]
        
        neutral_reviews = [
            "Average product, meets basic needs.",
            "Not bad, but could be better.",
            "Decent quality for the price.",
            "Okay product, nothing special.",
            "Functional but not outstanding."
        ]
        
        negative_reviews = [
            "Disappointed with the quality.",
            "Not worth the money.",
            "Product arrived damaged.",
            "Does not match the description.",
            "Poor build quality."
        ]
        
        if rating >= 4.5:
            return random.choice(positive_reviews)
        elif rating >= 3.5:
            return random.choice(neutral_reviews)
        else:
            return random.choice(negative_reviews)
    
    def generate_recommendations(self) -> List[Dict]:
        """生成推荐数据"""
        recommendations = []
        
        for user in self.users:
            # 为每个用户生成推荐
            num_recommendations = random.randint(5, 15)
            recommended_products = random.sample(self.products, k=min(num_recommendations, len(self.products)))
            
            for i, product in enumerate(recommended_products):
                algorithm = random.choice(self.algorithms)
                
                # 计算推荐分数（模拟算法评分）
                base_score = random.uniform(0.6, 0.95)
                
                # 根据用户-商品匹配度调整分数
                if product['category_id'] in user.get('preferred_categories', []):
                    base_score += 0.1
                
                recommendation = {
                    'user_id': user['user_id'],
                    'product_id': product['product_id'],
                    'algorithm': algorithm,
                    'score': round(min(1.0, base_score), 3),
                    'position': i + 1,
                    'timestamp': (datetime.now() - timedelta(days=random.randint(0, 7))).isoformat(),
                    'context': {
                        'user_pattern': user['behavior_pattern'],
                        'product_category': product['category_id'],
                        'user_segment': self.get_user_segment(user)
                    }
                }
                
                recommendations.append(recommendation)
        
        return recommendations
    
    def get_user_segment(self, user: Dict) -> str:
        """获取用户分群"""
        if user['vip_level'] >= 2:
            return 'VIP'
        elif user['purchase_count'] >= 10:
            return 'Loyal'
        elif user['purchase_count'] >= 1:
            return 'Regular'
        else:
            return 'New'
    
    def generate_ab_test_results(self) -> List[Dict]:
        """生成A/B测试结果"""
        ab_results = []
        
        variants = ['control', 'treatment_a', 'treatment_b']
        
        for day in range(7):  # 最近7天的A/B测试数据
            test_date = datetime.now() - timedelta(days=day)
            
            for variant in variants:
                # 基础指标（根据variant不同有所差异）
                base_ctr = 0.025
                base_conversion = 0.003
                
                if variant == 'treatment_a':
                    base_ctr *= 1.15  # 提升15%
                    base_conversion *= 1.20  # 提升20%
                elif variant == 'treatment_b':
                    base_ctr *= 1.25  # 提升25%
                    base_conversion *= 1.35  # 提升35%
                
                # 添加随机波动
                ctr = base_ctr + random.uniform(-0.005, 0.005)
                conversion_rate = base_conversion + random.uniform(-0.001, 0.001)
                
                result = {
                    'date': test_date.isoformat(),
                    'variant': variant,
                    'ctr': round(max(0, ctr), 4),
                    'conversion_rate': round(max(0, conversion_rate), 4),
                    'gmv': round(random.uniform(5000, 15000), 2),
                    'sample_size': random.randint(1000, 5000),
                    'statistical_significance': random.choice([True, False]),
                    'confidence_level': random.uniform(0.85, 0.99),
                    'test_duration_hours': 24
                }
                
                ab_results.append(result)
        
        return ab_results
    
    def generate_user_feedback(self) -> List[Dict]:
        """生成用户反馈数据"""
        feedbacks = []
        
        feedback_types = ['like', 'dislike', 'irrelevant', 'repetitive', 'helpful']
        feedback_weights = [0.4, 0.2, 0.2, 0.1, 0.1]
        
        # 从推荐数据中选择一部分生成反馈
        sample_recommendations = random.sample(self.recommendations, k=min(200, len(self.recommendations)))
        
        for rec in sample_recommendations:
            if random.random() < 0.3:  # 30%的推荐会收到反馈
                feedback_type = random.choices(feedback_types, weights=feedback_weights)[0]
                
                feedback = {
                    'user_id': rec['user_id'],
                    'product_id': rec['product_id'],
                    'algorithm': rec['algorithm'],
                    'feedback_type': feedback_type,
                    'reason': self.generate_feedback_reason(feedback_type),
                    'timestamp': (datetime.now() - timedelta(days=random.randint(0, 7))).isoformat(),
                    'rating': self.feedback_to_rating(feedback_type),
                    'context': rec['context']
                }
                
                feedbacks.append(feedback)
        
        return feedbacks
    
    def generate_feedback_reason(self, feedback_type: str) -> str:
        reasons = {
            'like': ['Good recommendation', 'Exactly what I wanted', 'Very relevant'],
            'dislike': ['Not interested', 'Poor quality suggestion', 'Does not match my taste'],
            'irrelevant': ['Not related to my interests', 'Wrong category', 'Off-topic'],
            'repetitive': ['Seen this before', 'Too many similar items', 'Getting bored'],
            'helpful': ['Useful suggestion', 'Discovered something new', 'Good discovery']
        }
        
        return random.choice(reasons.get(feedback_type, ['No specific reason']))
    
    def feedback_to_rating(self, feedback_type: str) -> int:
        rating_map = {
            'like': 5,
            'helpful': 4,
            'dislike': 2,
            'irrelevant': 1,
            'repetitive': 2
        }
        
        return rating_map.get(feedback_type, 3)
    
    def save_to_json(self, data: List[Dict], filename: str):
        filepath = f'data/{filename}'
        os.makedirs('data', exist_ok=True)
        
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        
        logger.info(f"数据已保存到 {filepath}，共 {len(data)} 条记录")
    
    def save_to_sqlite(self):
        db_path = 'dashboard/data/dashboard.db'
        os.makedirs('dashboard/data', exist_ok=True)
        
        conn = sqlite3.connect(db_path)
        
        # 保存用户数据 - 处理列表字段
        users_df = pd.DataFrame(self.users)
        users_df['preferred_categories'] = users_df['preferred_categories'].apply(json.dumps)
        # 确保所有列都是基本数据类型
        for col in users_df.columns:
            if users_df[col].dtype == 'object':
                users_df[col] = users_df[col].astype(str)
        users_df.to_sql('users', conn, if_exists='replace', index=False)
        
        # 保存商品数据 - 处理列表字段
        products_df = pd.DataFrame(self.products)
        products_df['features'] = products_df['features'].apply(json.dumps)
        # 确保所有列都是基本数据类型
        for col in products_df.columns:
            if products_df[col].dtype == 'object':
                products_df[col] = products_df[col].astype(str)
        products_df.to_sql('products', conn, if_exists='replace', index=False)
        
        # 保存行为数据 - 确保基本数据类型
        behaviors_df = pd.DataFrame(self.behaviors)
        for col in behaviors_df.columns:
            if behaviors_df[col].dtype == 'object':
                behaviors_df[col] = behaviors_df[col].astype(str)
        behaviors_df.to_sql('behaviors', conn, if_exists='replace', index=False)
        
        # 保存评分数据 - 确保基本数据类型
        ratings_df = pd.DataFrame(self.ratings)
        for col in ratings_df.columns:
            if ratings_df[col].dtype == 'object':
                ratings_df[col] = ratings_df[col].astype(str)
        ratings_df.to_sql('ratings', conn, if_exists='replace', index=False)
        
        # 保存推荐数据
        recommendations_df = pd.DataFrame(self.recommendations)
        # 处理嵌套的context字段
        recommendations_df['context'] = recommendations_df['context'].apply(json.dumps)
        # 确保所有列都是基本数据类型
        for col in recommendations_df.columns:
            if recommendations_df[col].dtype == 'object':
                recommendations_df[col] = recommendations_df[col].astype(str)
        recommendations_df.to_sql('recommendations', conn, if_exists='replace', index=False)
        
        # 保存A/B测试结果 - 确保基本数据类型
        ab_df = pd.DataFrame(self.ab_test_results)
        for col in ab_df.columns:
            if ab_df[col].dtype == 'object':
                ab_df[col] = ab_df[col].astype(str)
        ab_df.to_sql('ab_test_results', conn, if_exists='replace', index=False)
        
        # 保存用户反馈
        feedbacks_df = pd.DataFrame(self.feedbacks)
        feedbacks_df['context'] = feedbacks_df['context'].apply(json.dumps)
        # 确保所有列都是基本数据类型
        for col in feedbacks_df.columns:
            if feedbacks_df[col].dtype == 'object':
                feedbacks_df[col] = feedbacks_df[col].astype(str)
        feedbacks_df.to_sql('user_feedback', conn, if_exists='replace', index=False)
        
        conn.close()
        logger.info(f"数据已保存到SQLite数据库: {db_path}")
    
    def generate_all_data(self):
        logger.info("开始生成模拟数据...")
        
        # 1. 生成分类数据
        logger.info("生成分类数据...")
        self.categories = self.generate_categories()
        
        # 2. 生成用户数据
        logger.info("生成用户数据...")
        self.users = self.generate_users()
        
        # 3. 生成商品数据
        logger.info("生成商品数据...")
        self.products = self.generate_products()
        
        # 4. 生成用户行为数据
        logger.info("生成用户行为数据...")
        self.behaviors = self.generate_user_behaviors()
        
        # 5. 生成评分数据
        logger.info("生成评分数据...")
        self.ratings = self.generate_ratings()
        
        # 6. 生成推荐数据
        logger.info("生成推荐数据...")
        self.recommendations = self.generate_recommendations()
        
        # 7. 生成A/B测试结果
        logger.info("生成A/B测试结果...")
        self.ab_test_results = self.generate_ab_test_results()
        
        # 8. 生成用户反馈
        logger.info("生成用户反馈数据...")
        self.feedbacks = self.generate_user_feedback()
        
        # 保存数据
        logger.info("保存数据到文件...")
        self.save_to_json(self.users, 'users.json')
        self.save_to_json(self.products, 'products.json')
        self.save_to_json(self.behaviors, 'behaviors.json')
        self.save_to_json(self.ratings, 'ratings.json')
        self.save_to_json(self.recommendations, 'recommendations.json')
        self.save_to_json(self.ab_test_results, 'ab_test_results.json')
        self.save_to_json(self.feedbacks, 'user_feedback.json')
        
        # 保存到SQLite数据库
        self.save_to_sqlite()
        
        logger.info("✅ 所有数据生成完成！")
        
        # 输出数据统计
        self.print_statistics()
    
    def print_statistics(self):
        print("\n" + "="*60)
        print("📊 数据生成统计报告")
        print("="*60)
        print(f"👥 用户数: {len(self.users):,}")
        print(f"🛍️  商品数: {len(self.products):,}")
        print(f"📂 分类数: {len(self.categories)}")
        print(f"📈 行为数: {len(self.behaviors):,}")
        print(f"⭐ 评分数: {len(self.ratings):,}")
        print(f"🎯 推荐数: {len(self.recommendations):,}")
        print(f"🧪 A/B测试数: {len(self.ab_test_results)}")
        print(f"💬 反馈数: {len(self.feedbacks)}")
        
        # 行为类型分布
        behavior_counts = {}
        for behavior in self.behaviors:
            behavior_type = behavior['behavior_type']
            behavior_counts[behavior_type] = behavior_counts.get(behavior_type, 0) + 1
        
        print(f"\n📋 行为类型分布:")
        for behavior_type, count in behavior_counts.items():
            percentage = (count / len(self.behaviors)) * 100
            print(f"   {behavior_type}: {count:,} ({percentage:.1f}%)")
        
        # 用户分群统计
        pattern_counts = {}
        for user in self.users:
            pattern = user['behavior_pattern']
            pattern_counts[pattern] = pattern_counts.get(pattern, 0) + 1
        
        print(f"\n👤 用户行为模式分布:")
        for pattern, count in pattern_counts.items():
            percentage = (count / len(self.users)) * 100
            print(f"   {pattern}: {count:,} ({percentage:.1f}%)")
        
        print("="*60)

if __name__ == "__main__":
    generator = EnhancedDataGenerator()
    generator.generate_all_data()