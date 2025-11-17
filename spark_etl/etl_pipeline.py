#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml.recommendation import ALS
from pyspark.ml.evaluation import RegressionEvaluator
from datetime import datetime
import os

class ETLPipeline:
    def __init__(self):
        self.spark = SparkSession.builder \
            .appName("EcommerceETL") \
            .config("spark.sql.adaptive.enabled", "true") \
            .getOrCreate()
        
        self.spark.sparkContext.setLogLevel("WARN")
        
    def load_data(self, input_dir):
        print("正在加载数据...")
        
        self.users_df = self.spark.read.json(f"{input_dir}/users.json")
        self.products_df = self.spark.read.json(f"{input_dir}/products.json")
        self.behaviors_df = self.spark.read.json(f"{input_dir}/behaviors.json")
        self.ratings_df = self.spark.read.json(f"{input_dir}/ratings.json")
        
        print("数据加载完成:")
        print(f"用户数据: {self.users_df.count()} 条")
        print(f"商品数据: {self.products_df.count()} 条")
        print(f"行为数据: {self.behaviors_df.count()} 条")
        print(f"评分数据: {self.ratings_df.count()} 条")
        
    def data_cleaning(self):
        print("正在进行数据清洗...")
        
        self.users_df = self.users_df.dropDuplicates(['user_id'])
        self.users_df = self.users_df.filter(col('age').between(18, 65))
        
        self.products_df = self.products_df.dropDuplicates(['product_id'])
        self.products_df = self.products_df.filter(col('price') > 0)
        
        self.behaviors_df = self.behaviors_df.dropDuplicates()
        self.behaviors_df = self.behaviors_df.filter(col('behavior_type').isNotNull())
        
        self.ratings_df = self.ratings_df.dropDuplicates(['user_id', 'product_id'])
        self.ratings_df = self.ratings_df.filter(col('rating').between(1, 5))
        
        print("数据清洗完成")
        
    def sessionization_analysis(self):
        print("正在进行会话分割分析...")
        
        window_spec = Window.partitionBy("user_id").orderBy("timestamp")
        
        self.sessionized_df = self.behaviors_df \
            .withColumn("prev_timestamp", lag("timestamp").over(window_spec)) \
            .withColumn("time_diff", 
                       when(col("prev_timestamp").isNull(), 0)
                       .otherwise(unix_timestamp(col("timestamp")) - unix_timestamp(col("prev_timestamp")))) \
            .withColumn("new_session", 
                       when((col("time_diff") > 1800) | col("prev_timestamp").isNull(), 1).otherwise(0)) \
            .withColumn("session_id", 
                       concat(col("user_id"), lit("_"), sum("new_session").over(window_spec.rowsBetween(Window.unboundedPreceding, 0))))
        
        self.session_stats = self.sessionized_df.groupBy("user_id", "session_id").agg(
            count("*").alias("session_events"),
            min("timestamp").alias("session_start"),
            max("timestamp").alias("session_end"),
            count(when(col("behavior_type") == "purchase", 1)).alias("purchase_count"),
            count(when(col("behavior_type") == "view", 1)).alias("view_count")
        ).withColumn("session_duration", 
                    unix_timestamp(col("session_end")) - unix_timestamp(col("session_start")))
        
        print("会话分割分析完成")
        
    def build_rfm_model(self):
        print("正在构建RFM模型...")
        
        latest_behavior = self.behaviors_df.groupBy("user_id").agg(
            max("timestamp").alias("last_behavior_time")
        )
        
        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        
        recency_df = latest_behavior.withColumn(
            "recency", 
            datediff(lit(current_time), to_date(col("last_behavior_time")))
        )
        
        frequency_df = self.behaviors_df.filter(col("behavior_type") == "purchase").groupBy("user_id").agg(
            count("*").alias("purchase_frequency")
        )
        
        self.rfm_model = recency_df.join(frequency_df, "user_id", "left") \
            .fillna(0, ["purchase_frequency"])
        
        self.rfm_model = self.rfm_model \
            .withColumn("r_score", when(col("recency") <= 7, 5)
                                 .when(col("recency") <= 14, 4)
                                 .when(col("recency") <= 30, 3)
                                 .when(col("recency") <= 90, 2)
                                 .otherwise(1)) \
            .withColumn("f_score", when(col("purchase_frequency") >= 10, 5)
                                 .when(col("purchase_frequency") >= 5, 4)
                                 .when(col("purchase_frequency") >= 3, 3)
                                 .when(col("purchase_frequency") >= 1, 2)
                                 .otherwise(1))
        
        self.rfm_model = self.rfm_model \
            .withColumn("rfm_score", col("r_score") + col("f_score")) \
            .withColumn("user_segment", 
                       when(col("rfm_score") >= 8, "VIP")
                       .when(col("rfm_score") >= 6, "忠诚用户")
                       .when(col("rfm_score") >= 4, "普通用户")
                       .otherwise("新用户"))
        
        print("RFM模型构建完成")
        
    def collaborative_filtering(self):
        print("正在训练协同过滤模型...")
        
        als = ALS(
            maxIter=5,
            regParam=0.01,
            userCol="user_id",
            itemCol="product_id",
            ratingCol="rating",
            coldStartStrategy="drop"
        )
        
        self.cf_model = als.fit(self.ratings_df)
        
        predictions = self.cf_model.transform(self.ratings_df)
        evaluator = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
        rmse = evaluator.evaluate(predictions)
        
        print(f"协同过滤模型训练完成，RMSE: {rmse:.4f}")
        
    def feature_engineering(self):
        print("正在进行特征工程...")
        
        user_behavior_features = self.behaviors_df.groupBy('user_id').agg(
            count('*').alias('total_actions'),
            countDistinct('product_id').alias('unique_products'),
            sum(when(col('behavior_type') == 'purchase', 1).otherwise(0)).alias('purchase_count'),
            sum(when(col('behavior_type') == 'view', 1).otherwise(0)).alias('view_count')
        )
        
        product_behavior_features = self.behaviors_df.groupBy('product_id').agg(
            count('*').alias('total_views'),
            countDistinct('user_id').alias('unique_users'),
            sum(when(col('behavior_type') == 'purchase', 1).otherwise(0)).alias('purchase_count')
        )
        
        self.user_features = self.users_df.join(user_behavior_features, 'user_id', 'left')
        self.user_features = self.user_features.join(
            self.rfm_model.select('user_id', 'rfm_score', 'user_segment'), 'user_id', 'left'
        )
        
        self.product_features = self.products_df.join(product_behavior_features, 'product_id', 'left')
        
        self.user_product_interactions = self.behaviors_df.select(
            'user_id', 'product_id', 'behavior_type', 'timestamp'
        )
        
        print("特征工程完成")
        
    def save_results(self, output_dir):
        print("正在保存处理结果...")
        
        os.makedirs(output_dir, exist_ok=True)
        
        self.user_features.write.mode('overwrite').parquet(f"{output_dir}/user_features")
        
        self.product_features.write.mode('overwrite').parquet(f"{output_dir}/product_features")
        
        self.user_product_interactions.write.mode('overwrite').parquet(f"{output_dir}/user_product_interactions")
        
        self.user_preference_matrix.write.mode('overwrite').parquet(f"{output_dir}/user_preference_matrix")
        
        self.rfm_model.write.mode('overwrite').parquet(f"{output_dir}/rfm_model")
        
        self.session_stats.write.mode('overwrite').parquet(f"{output_dir}/session_stats")
        
        self.cf_model.save(f"{output_dir}/als_model")
        
        self.item_similarity.write.mode('overwrite').parquet(f"{output_dir}/item_similarity")
        
        stats = {
            'total_users': self.user_features.count(),
            'total_products': self.product_features.count(),
            'total_interactions': self.user_product_interactions.count(),
            'total_preferences': self.user_preference_matrix.count(),
            'total_sessions': self.session_stats.count(),
            'rfm_segments': self.rfm_model.select('user_segment').distinct().count()
        }
        
        stats_df = self.spark.createDataFrame([stats])
        stats_df.write.mode('overwrite').json(f"{output_dir}/statistics")
        
        print(f"处理结果已保存到 {output_dir}")
        
    def run_enhanced_pipeline(self, input_dir, output_dir):
        print("开始运行增强版ETL管道...")
        
        self.load_data(input_dir)
        self.data_cleaning()
        self.sessionization_analysis()
        self.build_rfm_model()
        self.collaborative_filtering()
        self.feature_engineering()
        self.save_results(output_dir)
        
        print("增强版ETL管道运行完成")
        
        print("\n处理结果统计:")
        print(f"用户特征维度: {self.user_features.count()} 行 x {len(self.user_features.columns)} 列")
        print(f"商品特征维度: {self.product_features.count()} 行 x {len(self.product_features.columns)} 列")
        print(f"用户-商品交互: {self.user_product_interactions.count()} 条记录")
        print(f"用户偏好矩阵: {self.user_preference_matrix.count()} 条记录")
        print(f"RFM用户分层: {self.rfm_model.count()} 条记录")
        print(f"会话统计: {self.session_stats.count()} 条记录")
        
        segment_distribution = self.rfm_model.groupBy('user_segment').agg(
            count('*').alias('user_count')
        ).orderBy('user_count', ascending=False)
        
        print("\nRFM用户分层分布:")
        segment_distribution.show()

def main():
    parser = argparse.ArgumentParser(description='增强版Spark ETL数据处理管道')
    parser.add_argument('--input', type=str, required=True, help='输入数据目录')
    parser.add_argument('--output', type=str, required=True, help='输出目录')
    
    args = parser.parse_args()
    
    pipeline = EnhancedETLPipeline()
    pipeline.run_enhanced_pipeline(args.input, args.output)
    
    pipeline.spark.stop()

if __name__ == "__main__":
    main()