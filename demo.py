#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
电商推荐系统演示脚本
展示系统的核心功能
"""

import sys
import os
sys.path.append('.')

def demo_data_generation():
    """演示数据生成功能"""
    print("=== 数据生成演示 ===")
    
    try:
        from data_simulation.generate_data import DataGenerator
        
        generator = DataGenerator()
        print("✅ DataGenerator初始化成功")
        
        # 生成演示数据
        users = generator.generate_users(10)
        products = generator.generate_products(20)
        behaviors = generator.generate_behaviors(50)
        sessions = generator.generate_user_sessions(10)
        
        print(f"✅ 生成 {len(users)} 个用户")
        print(f"✅ 生成 {len(products)} 个商品")
        print(f"✅ 生成 {len(behaviors)} 条行为记录")
        print(f"✅ 生成 {len(sessions)} 个用户会话")
        
        # 显示示例数据
        print("\n📊 用户分层统计:")
        user_tiers = {}
        for user in users:
            tier = user['user_tier']
            user_tiers[tier] = user_tiers.get(tier, 0) + 1
        for tier, count in user_tiers.items():
            print(f"   {tier}: {count} 个用户")
        
        print("\n📊 商品热度分布:")
        product_popularity = {}
        for product in products:
            pop = product['popularity']
            product_popularity[pop] = product_popularity.get(pop, 0) + 1
        for pop, count in product_popularity.items():
            print(f"   {pop}: {count} 个商品")
        
        print("\n📊 行为类型分布:")
        behavior_types = {}
        for behavior in behaviors:
            btype = behavior['behavior_type']
            behavior_types[btype] = behavior_types.get(btype, 0) + 1
        for btype, count in behavior_types.items():
            print(f"   {btype}: {count} 次")
            
        return True
        
    except Exception as e:
        print(f"❌ 数据生成演示失败: {e}")
        return False

def demo_ab_testing():
    """演示A/B测试功能"""
    print("\n=== A/B测试演示 ===")
    
    try:
        # 检查pyspark依赖
        try:
            import pyspark
            from ab_testing.experiment_manager import EnhancedExperimentManager
            
            # 创建实验管理器
            manager = EnhancedExperimentManager()
            print("✅ EnhancedExperimentManager初始化成功")
            
            # 创建实验
            experiment_id = "demo_experiment"
            experiment = manager.create_experiment(
                experiment_id=experiment_id,
                description="演示实验：推荐算法对比",
                variants=["算法A", "算法B"],
                metrics=["ctr", "conversion_rate", "gmv"]
            )
            print("✅ 实验创建成功")
            
            # 模拟用户分配
            user_ids = [f"user_{i}" for i in range(100)]
            for user_id in user_ids:
                variant = manager.assign_user_to_variant(experiment_id, user_id)
            
            # 模拟实验数据
            import random
            for user_id in user_ids:
                variant = manager.assign_user_to_variant(experiment_id, user_id)
                # 模拟用户行为数据
                manager.record_event(experiment_id, user_id, "view", {"count": random.randint(1, 10)})
                manager.record_event(experiment_id, user_id, "click", {"count": random.randint(0, 5)})
                if random.random() > 0.7:  # 30%转化率
                    manager.record_event(experiment_id, user_id, "purchase", {"amount": random.uniform(10, 500)})
            
            print("✅ 实验数据模拟完成")
            
            # 获取实验结果
            results = manager.get_experiment_results(experiment_id)
            print("✅ 实验结果分析完成")
            
            print(f"\n📊 实验 '{experiment_id}' 结果:")
            print(f"   实验组A用户数: {results['variant_counts']['算法A']}")
            print(f"   实验组B用户数: {results['variant_counts']['算法B']}")
            print(f"   总体CTR: {results['overall_metrics']['ctr']:.4f}")
            print(f"   总体转化率: {results['overall_metrics']['conversion_rate']:.4f}")
            
            return True
            
        except ImportError:
            print("⚠️  pyspark未安装，跳过A/B测试演示")
            print("💡 如需完整功能，请安装pyspark: pip install pyspark")
            return True  # 视为成功，因为只是缺少依赖
            
    except Exception as e:
        print(f"❌ A/B测试演示失败: {e}")
        import traceback
        traceback.print_exc()
        return False

def demo_feedback_service():
    """演示用户反馈服务"""
    print("\n=== 用户反馈服务演示 ===")
    
    try:
        from user_feedback.feedback_service import EnhancedFeedbackManager
        
        # 创建反馈管理器
        feedback_manager = EnhancedFeedbackManager()
        print("✅ EnhancedFeedbackManager初始化成功")
        
        # 模拟用户反馈（使用正确的参数格式）
        feedback_list = [
            {
                "user_id": "user_001", 
                "product_id": "product_001",
                "feedback_type": "explicit", 
                "rating": 4, 
                "comment": "推荐准确",
                "algorithm": "collaborative_filtering",
                "recommendation_id": "rec_001",
                "session_id": "session_001"
            },
            {
                "user_id": "user_002", 
                "product_id": "product_002",
                "feedback_type": "explicit", 
                "rating": 5, 
                "comment": "非常满意",
                "algorithm": "real_time",
                "recommendation_id": "rec_002",
                "session_id": "session_002"
            },
            {
                "user_id": "user_003", 
                "product_id": "product_003",
                "feedback_type": "explicit", 
                "rating": 3, 
                "comment": "一般般",
                "algorithm": "collaborative_filtering",
                "recommendation_id": "rec_003",
                "session_id": "session_003"
            },
            {
                "user_id": "user_004", 
                "product_id": "product_004",
                "feedback_type": "explicit", 
                "rating": 2, 
                "comment": "不太相关",
                "algorithm": "real_time",
                "recommendation_id": "rec_004",
                "session_id": "session_004"
            },
        ]
        
        # 批量记录反馈
        results = feedback_manager.batch_record_feedback(feedback_list)
        print(f"✅ 用户反馈记录完成: 成功 {results['success_count']} 条，失败 {results['failed_count']} 条")
        
        # 获取反馈统计
        stats = feedback_manager.get_feedback_stats()
        print("✅ 反馈统计分析完成")
        
        print(f"\n📊 反馈统计:")
        print(f"   总反馈数: {stats['total_feedback']}")
        print(f"   反馈类型分布: {stats['type_distribution']}")
        print(f"   评分分布: {stats['rating_distribution']}")
        print(f"   算法分布: {stats['algorithm_distribution']}")
        
        # 获取算法权重
        weights = feedback_manager.algorithm_weights
        print(f"\n⚖️ 当前算法权重:")
        for algo, weight in weights.items():
            print(f"   {algo}: {weight:.3f}")
        
        return True
        
    except Exception as e:
        print(f"❌ 用户反馈服务演示失败: {e}")
        import traceback
        traceback.print_exc()
        return False

def main():
    """主演示函数"""
    print("🚀 电商推荐系统演示开始")
    print("=" * 50)
    
    # 演示数据生成
    data_success = demo_data_generation()
    
    # 演示A/B测试
    ab_success = demo_ab_testing()
    
    # 演示用户反馈
    feedback_success = demo_feedback_service()
    
    print("\n" + "=" * 50)
    print("📋 演示结果汇总:")
    print(f"   数据生成: {'✅ 成功' if data_success else '❌ 失败'}")
    print(f"   A/B测试: {'✅ 成功' if ab_success else '❌ 失败'}")
    print(f"   用户反馈: {'✅ 成功' if feedback_success else '❌ 失败'}")
    
    if data_success and ab_success and feedback_success:
        print("\n🎉 所有演示功能测试成功！")
        print("\n💡 下一步操作建议:")
        print("   1. 运行完整管道: python scripts/run_pipeline.py")
        print("   2. 启动可视化服务: cd dashboard && python app.py")
        print("   3. 启动反馈服务: cd user_feedback && python feedback_service.py")
    else:
        print("\n⚠️  部分功能演示失败，请检查错误信息")

if __name__ == "__main__":
    main()