# Replicated database cho ClickHouse (1 shard × 3 replica)

Tài liệu này giải thích vì sao và cách stack Swarm (`deploy/swarm/deploy-compose.yml`) nhân bản dữ liệu ClickHouse mà **không phải sửa các file DDL/loader hiện có**.

> Trạng thái kiểm chứng: toàn bộ nội dung dưới đây được viết từ tài liệu ClickHouse và đọc code dự án, **chưa chạy thử trên cụm thật** (theo yêu cầu: user tự triển khai). Các điểm chưa chắc được đánh dấu ⚠.

## 1. Vấn đề của cấu hình cũ

`docker-compose-full.yml` có 2 server ClickHouse + 1 keeper và `cluster.xml` khai báo 2 replica, nhưng mọi bảng trong `src/sql_script/clickhouse/ddl/*.sql` là `MergeTree` / `ReplacingMergeTree` thường. Engine thường **không nhân bản**: ghi vào server A thì server B không có gì. Thêm nữa 1 keeper là điểm chết duy nhất.

## 2. Hai cách nhân bản và lựa chọn

| | Replicated database (đã chọn) | `ON CLUSTER` + `Replicated*MergeTree` |
|---|---|---|
| Sửa `ddl/*.sql` | Không | Có: ~30 bảng đổi engine + thêm `ON CLUSTER` |
| Sửa loader / script `ALTER`, `TRUNCATE`, `DROP VIEW` | Không | Có: thêm `ON CLUSTER` |
| DDL chạy ở đâu | 1 replica bất kỳ, tự lan sang replica khác qua DDL log trong Keeper | Gửi tới mọi host qua hàng đợi `distributed_ddl` |
| Replica mới | `CREATE DATABASE ... ENGINE=Replicated` là đủ, tự tạo lại toàn bộ bảng | Phải chạy lại DDL trên host mới |
| Hạn chế | Một số ALTER/engine đặc biệt (xem mục 6); SQL UDF không thuộc database | Linh hoạt hơn nhưng nhiều sửa đổi |

Chọn Replicated database vì dự án có nhiều file SQL (raw → bronze → silver → gold → mart, entity resolution, data quality) và quy ước "chỉ thêm, không sửa loader hiện có".

## 3. Cơ chế

1. `init/00_create_database.sql` chạy một lần:
   ```sql
   CREATE DATABASE ecommercial_warehouse
   ENGINE = Replicated('/clickhouse/databases/ecommercial_warehouse', '{shard}', '{replica}');
   ```
   `{shard}` và `{replica}` lấy từ `config/clickhouse/macros/chN.xml` (shard `1`, replica `replica_1/2/3`). Mỗi replica ghi tên mình vào Keeper dưới đường dẫn trên; đường dẫn này và macros **không được đổi** sau khi tạo.
2. Mọi `CREATE/ALTER/DROP` trong database này được ghi vào **DDL log** ở Keeper. Mỗi replica đọc log và áp dụng tuần tự.
3. Bảng `ENGINE = MergeTree` / `ReplacingMergeTree(updated_at)` tạo trong database này được ClickHouse tự đổi thành `ReplicatedMergeTree` / `ReplicatedReplacingMergeTree` với đường dẫn lấy từ `default_replica_path` + `default_replica_name` (đặt trong `config.d/11-keeper.xml`). ⚠ Hành vi tự chuyển này phụ thuộc phiên bản (image `26.7`); nếu bảng ra engine không có tiền tố `Replicated`, xem mục 7.
4. Dữ liệu (part) được replicate bằng cơ chế của `Replicated*MergeTree` qua Keeper + HTTP interserver (cổng 9009, tên host lấy từ `interserver_http_host`).
5. Replica tắt rồi bật lại tự bắt kịp DDL log và tải các part còn thiếu.

## 4. Những thứ KHÔNG thuộc database nên được xử lý riêng

- **SQL UDF** (`CREATE FUNCTION`): các hàm `er_*` (entity resolution), `dq_*` (data quality), `mart_price_band`, `mart_discount_band`. UDF là đối tượng cấp server, Replicated database không nhân bản chúng. Giải pháp: `<user_defined_zookeeper_path>/clickhouse/udf</user_defined_zookeeper_path>` trong `11-keeper.xml`, nhờ đó `CREATE FUNCTION` chạy một lần là có trên cả 3 replica. Chạy lại các file có `CREATE FUNCTION` (`mart_ddl.sql`, `00_dq_setup.sql`, `load_silver_name_alias.sql`) một lần trên 1 replica sau khi cụm chạy.
- **User / quyền**: user admin tạo từ Swarm secret ở cả 3 server (giống nhau). User tạo thêm bằng SQL (`CREATE USER`) chỉ nằm trên replica đã chạy lệnh trừ khi cấu hình thêm `replicated` access storage; hiện không dùng.

## 5. Tác động lên bảng và truy vấn

Kết luận sau khi đọc code dự án:

| Hạng mục | Cần đổi? | Ghi chú |
|---|---|---|
| `ddl/{raw,bronze,silver,gold,mart}_ddl.sql` | Không | Engine tự chuyển (⚠ mục 3.3) |
| Loader bronze/silver/gold/mart (`INSERT ... SELECT`) | Không | Ghi vào 1 replica, tự nhân bản |
| Mart loader `ALTER TABLE <mart> REPLACE PARTITION tuple() FROM <mart>__stage` | Không về cú pháp | Cả 2 bảng đều Replicated và cùng cấu trúc nên hợp lệ. Lỗi `renameat2` ở Windows bind mount không còn vì chạy trên Linux. ⚠ cần thử |
| `DROP VIEW IF EXISTS` + `CREATE VIEW` | Không | View nhân bản qua DDL log |
| `gold_*` ReplacingMergeTree + `FINAL` | Không | Vẫn phải `FINAL`; merge chạy độc lập trên từng replica |
| Idempotency (`idempotency_key`, dedup trong query đọc raw) | Không | Giữ nguyên. Replicated*MergeTree còn bỏ block INSERT trùng y hệt (`insert_deduplicate`) nên Spark retry an toàn hơn |
| **`entity_resolution/load_silver_name_alias.sql`** | **Có thể**, ⚠ | Xem 5.1 |
| `data_quality/*.sql`, `run_dq.sh` | Không (chạy trên 1 replica) | `dq_check_result` ghi vào 1 replica rồi tự nhân bản |
| `test_data/*` dùng `remote('localhost:9000', ...)` | Cần đổi host/user/password khi chạy trên cụm | `localhost` sẽ trỏ về replica đang chạy; user `default` giờ chỉ vào được từ localhost |
| Spark: `jdbc:clickhouse://clickhouse-server:8123/...` | Có (làm sau, ngoài phạm vi đợt này) | → danh sách 3 host có failover; ghi user/password từ secret thay vì hardcode |
| Spark/crawler: `kafka-1:9092` | Có (làm sau) | → `kafka-1:9093,kafka-2:9093,kafka-3:9093` (listener INTERNAL trong overlay); client ngoài Swarm dùng 9092 với IP node |
| Dashboard (Streamlit) | Có (làm sau) | Trỏ host ClickHouse, dùng `clickhouse-1:8123` hoặc nhiều host |

### 5.1 `joinGet` với bảng `Join` (rủi ro chính)

`load_silver_name_alias.sql` tạo `silver_name_alias_join` với `ENGINE = Join(ANY, LEFT, entity_type, name)` rồi chạy `ALTER TABLE ... UPDATE name_alias = joinGetOrNull('ecommercial_warehouse.silver_name_alias_join', ...)`.

- Engine `Join` **không có phiên bản Replicated**. Trong Replicated database, câu `CREATE TABLE` được áp dụng trên cả 3 replica, nhưng `INSERT` nạp dữ liệu vào bảng Join chỉ chạy trên replica nhận lệnh.
- `ALTER ... UPDATE` trên bảng Replicated là **mutation chạy trên mọi replica**. Replica nào có bảng Join rỗng sẽ cho `joinGetOrNull = NULL` → `ifNull(..., name)` đặt alias = chính nó → **dữ liệu lệch giữa các replica**.
- Cách xử lý đề xuất (làm khi triển khai file này, chưa làm ở đợt hạ tầng): (a) nạp bảng Join trên cả 3 replica trước khi chạy mutation (chạy bước `INSERT INTO silver_name_alias_join` lần lượt trên từng host), hoặc (b) đổi sang `dictGet` với dictionary đọc từ bảng `silver_name_alias`, hoặc (c) bỏ mutation và tính alias bằng `INSERT ... SELECT` vào bảng mới. Nên chọn (b) hoặc (c) vì không phụ thuộc trạng thái trong RAM của từng replica.
- Trước khi sửa, kiểm tra bằng cách chạy file trên cụm thật và so sánh `SELECT cityHash64(name, name_alias) ...` giữa 3 replica.

### 5.2 Nhất quán khi đọc

Một `INSERT` hoàn tất trên replica A có thể chưa hiện ở replica B trong vài chục mili giây. Các loader nhiều bước (bronze → silver → gold → mart) nên dùng **cùng một endpoint** (ví dụ luôn `clickhouse-1`), hoặc bật theo session:

```sql
SET select_sequential_consistency = 1;   -- đọc luôn thấy dữ liệu đã quorum
SET insert_quorum = 2;                   -- ghi xác nhận khi 2/3 replica đã có
```
Không bật mặc định vì giảm tốc độ và làm INSERT lỗi khi chỉ còn 1 replica sống.

## 6. Hạn chế của Replicated database

- Engine không replicate được (`Join`, `Memory`, `File`, `Set`, ...) vẫn tạo được nhưng dữ liệu là cục bộ từng replica.
- DDL nặng (`ALTER` lớn) chạy tuần tự trên từng replica; khi replica tắt, DDL xếp hàng chờ nó.
- Không đổi lại `shard`/`replica` macros sau khi tạo; muốn đổi tên replica phải xoá replica và tạo lại.
- Keeper mất quorum (còn dưới 2/3) → DDL và INSERT vào bảng Replicated bị từ chối (chỉ đọc được). Vì vậy cần 3 keeper và đặt ở 3 máy khác nhau.

## 7. Nếu engine không tự chuyển sang Replicated ⚠

Kiểm tra sau khi tạo bảng:
```sql
SELECT name, engine FROM system.tables WHERE database = 'ecommercial_warehouse';
```
Nếu thấy `MergeTree` (không có `Replicated`): đổi sang phương án B, thêm vào `deploy/swarm/config/clickhouse/users.d/10-profile.xml` setting của phiên bản đang chạy cho phép ép engine Replicated (tên setting thay đổi theo bản; tra `system.settings WHERE name LIKE '%replicated%'`), hoặc sửa DDL sang `ReplicatedMergeTree`/`ReplicatedReplacingMergeTree` (không tham số, dùng macro mặc định) trong một bản sao `ddl/` riêng để không đụng bản gốc.

## 8. Checklist kiểm tra sau khi triển khai

```bash
# trên manager (cần clickhouse-client hoặc docker run như scripts/03_init_clickhouse.sh)
SELECT * FROM system.clusters WHERE cluster = 'warehouse_cluster';     -- 3 dòng, 1 shard
SELECT name, engine FROM system.databases WHERE name='ecommercial_warehouse';  -- Replicated
SELECT * FROM system.zookeeper WHERE path = '/clickhouse/databases';   -- DB đã đăng ký
-- tạo bảng ở replica 1, kiểm tra ở replica 3:
SELECT engine FROM system.tables WHERE database='ecommercial_warehouse' AND name='raw_product_snapshot';
-- chèn 1 dòng ở replica 1 -> đếm ở replica 3
-- stop clickhouse-2 (docker service scale ecom_clickhouse-2=0), INSERT ở replica 1, bật lại -> replica 2 tự bắt kịp
SELECT * FROM system.replicas WHERE database='ecommercial_warehouse';  -- is_readonly=0, absolute_delay nhỏ
SELECT name FROM system.functions WHERE origin='SQLUserDefined';       -- UDF có trên cả 3
```
