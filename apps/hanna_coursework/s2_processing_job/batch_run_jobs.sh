#!/bin/bash
# ============================================================
# QUY TRÌNH CHẠY SPARK JOB — LƯU LẠI THAM KHẢO
# ============================================================

# ------------------------------------------------------------
# CÁCH 1 — LOCAL MODE (SPARK_MASTER = "local[*]")
# Dùng khi: chạy trên host, không cần container spark-master/worker
# Yêu cầu config.py:
#   SPARK_MASTER = "local[*]"
#   KAFKA_BROKER = "localhost:9092"
#   MINIO_ENDPOINT = "http://localhost:9000"
#   SCHEMA_REGISTRY_URL = "http://localhost:8081"
# ------------------------------------------------------------

# Bước 1: Up các service cần thiết (KHÔNG cần spark-master/spark-worker)
docker compose up -d kafka schema-registry minio minio-init

# Bước 2: Tạo thư mục event log trên HOST (nếu chưa có, tránh lỗi ghi log)
mkdir -p /tmp/spark-events

# Bước 3: Chạy job trực tiếp từ host
#   LƯU Ý: dùng dạng module (KHÔNG có .py ở cuối), vì -m yêu cầu tên module
#   ví dụ ĐÚNG:  python -m hanna_coursework.s2_processing_job.batch_bronze
#   ví dụ SAI:   python -m hanna_coursework.s2_processing_job.batch_bronze.py
python -m hanna_coursework.s2_processing_job.batch_bronze


# ------------------------------------------------------------
# CÁCH 2 — CLUSTER MODE (SPARK_MASTER = "spark://spark-master:7077")
# Dùng khi: chạy qua container spark-worker, submit job vào cluster thật
# Yêu cầu config.py (nhánh else/cluster — hostname NỘI BỘ DOCKER,
# KHÔNG dùng "localhost"):
#   SPARK_MASTER        = "spark://spark-master:7077"
#   KAFKA_BROKER         = "kafka:19092"
#   MINIO_ENDPOINT        = "http://minio:9000"
#   SCHEMA_REGISTRY_URL   = "http://schema-registry:8081"
# ------------------------------------------------------------

# Bước 1: Up toàn bộ service, bao gồm spark-master + spark-worker
docker compose up -d kafka schema-registry minio minio-init spark-master spark-worker hive-metastore trino

# Bước 2: docker-compose.yml PHẢI có các mục sau cho spark-master & spark-worker
#   - environment:
#       - PYTHONPATH=/opt/spark-apps      # để import package hanna_coursework
#                                           # mà không cần --py-files/zip
#   - volumes:
#       - ./apps:/opt/spark-apps           # code Python
#       - ./spark-ivy:/tmp/.ivy            # cache jar Maven, tránh tải lại
#       - ./warehouse:/opt/spark/warehouse
#
# Nếu vừa sửa docker-compose.yml, áp dụng lại:
#   docker compose up -d --force-recreate spark-master spark-worker



# Bước 3: Copy code vào thư mục mount (./apps → /opt/spark-apps trong container)
#   - Copy CẢ THƯ MỤC PACKAGE (không cần zip, nhờ PYTHONPATH ở bước 2):
cp -r hanna_coursework ./apps/
#   - Copy script chạy chính:
cp hanna_coursework/s2_processing_job/batch_bronze.py ./apps/batch_bronze.py
cp hanna_coursework/s2_processing_job/batch_silver.py ./apps/batch_silver.py
# Bước 4: Tạo thư mục event log TRONG CONTAINER (mất khi container bị recreate)
docker exec -it spark-worker mkdir -p /tmp/spark-events

# Bước 5 (tuỳ chọn, chỉ cần làm 1 lần): kiểm tra config đang được container đọc
#   đúng cluster hostname, tránh lỗi "Connection to node -1 (localhost/...)"
docker exec -it spark-worker python3 -c \
  "from hanna_coursework.config import RUN_MODE, KAFKA_BROKER, MINIO_ENDPOINT; print(RUN_MODE, KAFKA_BROKER, MINIO_ENDPOINT)"
#   Kết quả mong đợi: cluster kafka:19092 http://minio:9000
#   Nếu vẫn ra "localhost:..." → sửa lại nhánh else trong config.py,
#   copy lại vào ./apps/hanna_coursework/config.py rồi chạy lại lệnh này.

# Bước 6: Submit job từ bên trong container spark-worker
#   --conf spark.jars.ivy=/tmp/.ivy : chỉ định thư mục cache jar (tránh tải lại mỗi lần,
#                                      map ra ./spark-ivy trên host qua volume)
#   --packages ...                  : các thư viện cần thiết (delta, kafka, avro, s3a)
#   KHÔNG cần --py-files (đã dùng PYTHONPATH)
#   KHÔNG cần --master (đã set SPARK_MASTER trong config.py, code tự đọc)
docker exec -it spark-worker /opt/spark/bin/spark-submit \
    --conf spark.jars.ivy=/tmp/.ivy \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-avro_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.375 \
    /opt/spark-apps/batch_bronze.py

# Theo dõi job trên Spark Master UI: http://localhost:8083

# 1. Sync code (loại .git, tránh lỗi permission)
rsync -a --exclude='.git' hanna_coursework/ ./apps/hanna_coursework/

# 2. Copy script chạy chính
cp hanna_coursework/s2_processing_job/batch_bronze.py ./apps/batch_bronze.py

# 3. Tạo thư mục event log trong container
docker exec -it spark-worker mkdir -p /tmp/spark-events

# 4. Kiểm tra config đã đúng cluster mode chưa
docker exec -it spark-worker python3 -c \
  "from hanna_coursework.config import RUN_MODE, KAFKA_BROKER, MINIO_ENDPOINT; print(RUN_MODE, KAFKA_BROKER, MINIO_ENDPOINT)"

# 5. Submit job
docker exec -it spark-worker /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    --conf spark.jars.ivy=/tmp/.ivy \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.spark:spark-avro_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.375 \
    /opt/spark-apps/batch_bronze.py

# ------------------------------------------------------------
# LỆNH DEBUG HỮU ÍCH (dùng khi job lỗi)
# ------------------------------------------------------------

# Xem cấu trúc file/thư mục thực tế trong container (kiểm tra path đúng chưa)
docker exec -it spark-worker find /opt/spark-apps -maxdepth 3

# Kiểm tra biến môi trường PYTHONPATH đã áp dụng chưa
docker exec -it spark-worker env | grep PYTHONPATH

# Kiểm tra giá trị config THỰC SỰ được Python đọc (không phải file trên host)
docker exec -it spark-worker python3 -c \
  "from hanna_coursework.config import KAFKA_BROKER, RUN_MODE; print(RUN_MODE, KAFKA_BROKER)"

# Kiểm tra jar đã cache đầy đủ chưa (0 downloaded = đã cache tốt)
docker exec -it spark-worker find /tmp/.ivy/cache/com.amazonaws -name "*.jar"
#   Nếu chỉ thấy file đuôi ".jar.part" → tải bị lỗi giữa chừng, xoá và tải lại:
docker exec -it spark-worker rm -f /tmp/.ivy/cache/com.amazonaws/aws-java-sdk-bundle/jars/aws-java-sdk-bundle-1.12.375.jar.part

# Kiểm tra dung lượng ổ đĩa trong container (đề phòng hết dung lượng /tmp)
docker exec -it spark-worker df -h /tmp

# Xoá __pycache__ nếu nghi ngờ Python đang chạy bytecode cũ thay vì file mới
docker exec -it spark-worker find /opt/spark-apps -name "__pycache__" -exec rm -rf {} +
# Check batch hiện tại đang ở đâu:
tail -1 hanna_coursework/s1_data_generators/data_output/streaming/batch_articles.jsonl | python3 -c "import json,sys; print(json.loads(sys.stdin.read())['batch_id'])"
# ------------------------------------------------------------
# LƯU Ý CHUNG — TRÁNH LỖI LẶP LẠI
# ------------------------------------------------------------
# 1. Không trộn lẫn 2 chế độ: nếu SPARK_MASTER="local[*]" thì Kafka/MinIO
#    phải trỏ "localhost:...". Nếu SPARK_MASTER="spark://spark-master:7077"
#    thì Kafka/MinIO phải trỏ hostname nội bộ docker ("kafka:19092", "minio:9000").
#    → LỖI HAY GẶP NHẤT: copy-paste nhánh "local" sang nhánh "else" (cluster)
#      nhưng quên đổi "localhost" thành tên service. Luôn double-check bằng
#      lệnh debug "python3 -c ... print(RUN_MODE, KAFKA_BROKER)" ở trên.
#
# 2. Cluster mode: job .py và package PHẢI nằm trong thư mục đã mount vào
#    container (vd ./apps → /opt/spark-apps), nếu không container sẽ báo
#    "No such file or directory" hoặc "ModuleNotFoundError".
#
# 3. Cluster mode dùng python -m sẽ KHÔNG hoạt động — bắt buộc dùng
#    spark-submit để kết nối được tới Spark Master. python -m chỉ dùng
#    cho local mode chạy trực tiếp trên host.
#
# 4. Relative import (from ..config import *) sẽ lỗi khi chạy qua
#    spark-submit trực tiếp (script độc lập, không có __package__).
#    Luôn dùng absolute import: from hanna_coursework.config import *
#
# 5. Container bị "docker compose up -d" / "--force-recreate" sẽ xoá
#    các thư mục tạm trong /tmp (vd /tmp/spark-events) nếu KHÔNG được
#    mount volume — cần tạo lại bằng "mkdir -p" sau mỗi lần recreate.
#
# 6. Package tải lần đầu qua --packages sẽ chậm (jar lớn như
#    aws-java-sdk-bundle ~280MB có thể mất 15-20 phút tuỳ mạng).
#    Dùng --conf spark.jars.ivy=/tmp/.ivy (mount ra ./spark-ivy trên host)
#    để cache, lần sau chạy lại gần như tức thì (0 downloaded).
#    Nếu tải bị lỗi giữa chừng (mạng đứt), Ivy để lại file ".jar.part"
#    dở dang → mỗi lần chạy sau sẽ tải lại từ đầu cho đến khi file đó
#    được xoá và tải trọn vẹn thành công.
#
# 7. spark.jars.packages khai báo TRONG CODE (SparkSession.builder.config)
#    không hoạt động ổn định với spark-submit cluster mode — phải truyền
#    qua flag "--packages" ở dòng lệnh spark-submit.
#
# 8. Kiểm tra bucket MinIO (biến MINIO_BUCKET trong config.py) khớp đúng
#    tên bucket đã được minio-init tạo trong docker-compose.
#
# 9. Dữ liệu Kafka topic phải có sẵn (chạy S1 producer trước) trước khi
#    chạy job đọc (bronze/traffic_stream_job), nếu không sẽ đọc DataFrame rỗng.

# Kafka offset cũng "sạch" về 0
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic news_articles
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic news_users