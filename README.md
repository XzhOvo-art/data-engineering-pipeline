# data-engineering-pipeline

一个端到端数据管道练习项目：从埋点事件采集，到分层建模，再到指标看板。

```
producer (Python)
   -> data/raw/*.jsonl        原始落地 (ODS)
   -> PySpark                 清洗 / 去重 / 类型收敛 (DWD)
   -> dbt (Postgres)          分层建模 ODS -> DWD -> DWS -> ADS
   -> Streamlit               指标看板
```

## 目录结构

| 目录 | 说明 |
|---|---|
| `ingestion/` | 模拟埋点事件的生成器，落地为按天分区的 JSONL |
| `spark_jobs/` | PySpark 清洗作业，输出 Parquet |
| `dbt_project/` | dbt 模型，数仓分层与指标定义 |
| `orchestration/` | Airflow DAG，串起采集 -> 计算 -> 建模 |
| `quality/` | 数据质量断言 |
| `dashboards/` | Streamlit 看板 |

## 快速开始

```bash
# 1. 起基础设施
docker compose up -d

# 2. 装依赖
pip install -r requirements.txt

# 3. 生成样本数据
python ingestion/producer.py --days 7 --events-per-day 200000

# 4. 跑 Spark 清洗
python spark_jobs/transform.py

# 5. 建数仓
cd dbt_project && dbt run && dbt test

# 6. 起看板
streamlit run dashboards/app.py
```

## 数仓分层

- **ODS**：原始事件，只追加，不修改
- **DWD**：清洗后的事件明细，主键去重，类型明确
- **DWS**：按用户 / 按天的宽表聚合
- **ADS**：面向看板的指标表（DAU、留存、转化漏斗）

## Roadmap

- [ ] 接入 Kafka 做实时链路
- [ ] 增量抽取与幂等重跑
- [ ] 数据质量接入 Great Expectations
- [ ] CI：dbt build + 质量断言

## 参考

架构思路参考 DataTalksClub/data-engineering-zoomcamp 与 dbt 官方示例，代码为自行实现。
