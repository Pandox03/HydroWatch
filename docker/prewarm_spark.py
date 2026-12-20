"""Telecharge a la construction de l'image les JAR Delta + Kafka (cache Ivy) :
les conteneurs demarrent ensuite sans acces internet ni attente."""
import sys

sys.path.insert(0, "/opt/hydrowatch")
from hydrowatch.lake import build_spark  # noqa: E402

spark = build_spark("prewarm", kafka=True)
spark.range(3).write.format("delta").mode("overwrite").save("/tmp/prewarm_delta")
print("rows:", spark.read.format("delta").load("/tmp/prewarm_delta").count())
spark.stop()
