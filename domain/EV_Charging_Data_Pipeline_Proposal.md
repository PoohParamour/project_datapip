# EV Charging Station Analytics
## End-to-End Data Pipeline สำหรับวิเคราะห์การใช้งานสถานีชาร์จรถยนต์ไฟฟ้า

**รายวิชา:** 06026239 Data Pipeline Architecture  
**สถานะ:** ร่างเตรียมปรึกษาอาจารย์ (ก่อนคาบที่ 3) และแนวทางจัดทำ M1  
**ชื่อกลุ่ม / สมาชิก 5–6 คน / ผู้ประสานงาน:** รอระบุ

## 1. โดเมนและปัญหาธุรกิจ

ผู้ให้บริการสถานีชาร์จรถยนต์ไฟฟ้าต้องทราบว่าช่วงเวลาใดมีความต้องการชาร์จสูง เครื่องชาร์จใดถูกใช้งานมาก และต้นทุนพลังงานมีแนวโน้มอย่างไร เพื่อวางแผนจำนวนเครื่องชาร์จ จัดสรรทรัพยากร และบริหารต้นทุนได้เหมาะสม

โครงงานจะสร้าง Data Pipeline ที่รวบรวมข้อมูลการชาร์จ EV และอัตราค่าไฟฟ้า นำมาทำความสะอาด ตรวจสอบคุณภาพ จัดเก็บใน Data Lake และ Data Warehouse และสร้าง Dashboard โดยให้กระบวนการทำงานอัตโนมัติด้วย Apache Airflow

**วัตถุประสงค์**

1. พัฒนา End-to-End Data Pipeline สำหรับข้อมูลการชาร์จ EV และอัตราค่าไฟฟ้า
2. รองรับการนำเข้าข้อมูลใหม่และข้อมูลแก้ไขแบบ Incremental Load และรันซ้ำได้โดยไม่เกิดข้อมูลซ้ำ (Idempotency)
3. สร้าง Data Mart และ Dashboard เพื่อวิเคราะห์การใช้งานและประมาณต้นทุนพลังงาน
4. ประเมินประสิทธิภาพของ Pipeline โดยเปรียบเทียบทางเลือกด้วยตัวเลขที่วัดจริง

**ขอบเขต:** เริ่มจากสถานที่ (site) Caltech ในสหรัฐอเมริกา ไม่จำเป็นต้องใช้ข้อมูลสภาพอากาศหรือพัฒนา AI; ข้อมูลการชาร์จเป็นข้อมูลย้อนหลังจริงที่นำมา replay ผ่าน OLTP จำลอง ส่วนค่าไฟเป็นอัตราอ้างอิงสำหรับการประมาณต้นทุน ไม่ใช่ยอดบิลจริงของ Caltech

## 2. ผู้ใช้งานปลายทาง

| ผู้ใช้งาน | การตัดสินใจที่ข้อมูลสนับสนุน |
|---|---|
| EV Charging Operations Manager | วางแผนความจุและจัดการช่วงเวลาที่มีผู้ใช้สูง |
| Facility / Station Manager | จัดสรรเครื่องชาร์จและตรวจสอบการจอดค้างหลังชาร์จเสร็จ |
| Finance / Energy Manager | ประเมินงบพลังงานและเปรียบเทียบสถานการณ์ค่าไฟ |

## 3. คำถามธุรกิจและนิยามตัวชี้วัด (KPI)

อย่างน้อย 3 คำถามตามโจทย์; เสนอ 5 ข้อให้กลุ่มคัดเลือก

| คำถามธุรกิจ | KPI และสูตร | Grain / เงื่อนไข | เจ้าของ |
|---|---|---|---|
| 1. ช่วงเวลาใดมีความต้องการชาร์จสูงที่สุด? | Session Count = COUNT(DISTINCT session_id) | Site × วัน × ชั่วโมงเริ่มเสียบปลั๊กตามเวลาท้องถิ่น; นับเฉพาะรายการผ่าน DQ | Operations Manager |
| 2. เครื่องชาร์จใดมีการใช้งานมากที่สุด? | Total Occupied Hours = SUM(disconnect_time − connection_time) / 3600 เมื่อผลต่างเป็นวินาที | เครื่องชาร์จ × วัน; ต้องแยกระยะเวลาตามขอบเขตวันเมื่อข้ามวัน; ไม่เท่ากับเวลาที่จ่ายไฟจริง | Station Manager |
| 3. แต่ละวัน/เดือนมีการใช้พลังงานเท่าไร และต้นทุนพลังงานประมาณเท่าไร? | Energy = SUM(kwh_delivered); Estimated Energy Cost = SUM(kwh_delivered × reference_rate_usd_per_kwh) | Site × วัน/เดือนที่เริ่ม session; ใช้ flat rate อ้างอิงที่กำหนดและระบุสกุล USD; หากไม่พบอัตราที่ตรงกันให้แจ้งต้นทุนไม่พร้อม ห้ามแทนด้วย 0 | Energy Manager |
| 4. ผู้ใช้งานจอดค้างหลังชาร์จเสร็จมากเพียงใด? | Avg Post-Charge Idle Minutes = AVG((disconnect_time − done_charging_time) / 60) เมื่อผลต่างเป็นวินาที | เครื่องชาร์จ × เดือนที่เริ่ม session; เฉพาะรายการที่ทราบ done_charging_time และลำดับเวลาถูกต้อง | Station Manager |
| 5. การใช้งานเติบโตขึ้นหรือลดลงเมื่อเทียบเดือนก่อน? | MoM Session Growth = (sessions_this_month − sessions_prev_month) / sessions_prev_month × 100 | Site × เดือน; เดือนก่อนต้องมีข้อมูลครบและจำนวนมากกว่า 0 | Operations Manager |

หมายเหตุ: ไม่เรียก KPI ข้อ 2 ว่า Utilization Rate จนกว่าจะมีข้อมูลช่วงเวลาเปิดให้บริการของเครื่องชาร์จจริงหรือสมมติที่ระบุชัดเจน หากต้องการอัตราการใช้งาน (%) ให้ใช้เวลาถูกครอบครองจริงที่อยู่ในช่วงเปิดบริการ / เวลาที่เครื่องพร้อมให้บริการ × 100 โดยจัดการช่วงเวลาซ้อนทับและข้ามวันก่อนคำนวณ

## 4. แหล่งข้อมูล (อย่างน้อย 2 ประเภท)

### Source A — PostgreSQL OLTP (ข้อมูลการชาร์จจาก ACN-Data)

- **ต้นทาง:** [Caltech ACN-Data](https://ev.caltech.edu/dataset)
- **ประเภท:** ฐานข้อมูลเชิงสัมพันธ์จำลอง โดยนำข้อมูลจริงย้อนหลังมาทยอยบันทึกผ่าน data replay script
- **การเข้าถึงข้อมูลต้นฉบับ:** Web Interface ดาวน์โหลด JSON หรือ REST API (ต้องลงทะเบียนเพื่อรับ token); เริ่มใช้ไฟล์ JSON เพื่อลดความซับซ้อน
- **คอลัมน์ที่ต้องใช้:**

| ฟิลด์ต้นฉบับ | ความหมาย |
|---|---|
| sessionID | รหัสการชาร์จแต่ละครั้ง |
| siteID / clusterID | รหัสสถานที่ / กลุ่มเครื่องชาร์จ |
| stationID | รหัสเครื่องชาร์จ |
| connectionTime | เวลาเริ่มเสียบปลั๊ก |
| disconnectTime | เวลาถอดปลั๊ก |
| doneChargingTime | เวลาที่มีการจ่ายกระแสครั้งสุดท้าย (ถ้ามี) |
| kWhDelivered | พลังงานที่จ่ายให้รถ (kWh) |
| timezone | เขตเวลาของสถานที่ |

- **คอลัมน์เพิ่มใน OLTP:** created_at, updated_at, change_seq (ลำดับการเปลี่ยนแปลงที่สร้างโดยระบบจำลอง), record_status
- **ปริมาณ:** วางเป้าหมายเริ่มต้น 10,000–50,000 sessions หากข้อมูลที่ดาวน์โหลดได้เพียงพอ; งานวิจัยต้นฉบับปี 2019 รายงานมากกว่า 30,000 sessions จากหลายสถานที่ ไม่ใช่จำนวนปัจจุบันของ Caltech เพียงแห่งเดียว ต้องนับจริงหลังดาวน์โหลด
- **ความถี่:** Replay เป็น batch ทุก 5 นาที (หรือเร่งเวลาเมื่อ demo) โดยเก็บเวลาเกิดเหตุการณ์จริงแยกจากเวลาที่ระบบนำเข้า
- **สิทธิ์และความเป็นส่วนตัว:** แหล่งข้อมูลเปิดให้เข้าถึงเพื่อการศึกษาและวิจัย; ยังต้องตรวจเงื่อนไขการใช้/เผยแพร่ก่อนแนบข้อมูลดิบ อ้างอิงงานวิจัยต้นฉบับ ไม่เก็บ userID, userInputs หรือข้อมูลที่ไม่จำเป็น

### Source B — Electricity Reference Rate (CSV หรือ API)

- **แหล่งจริงที่แนะนำ:** [OpenEI Utility Rate Database API](https://openei.org/services/doc/rest/util_rates/?version=7) ซึ่งมีข้อมูลโครงสร้างอัตราค่าไฟสหรัฐฯ และค้นหาอัตราตามวันที่มีผลได้ ต้องขอ API key
- **แหล่งตรวจเทียบ:** [Pasadena Water & Power — เอกสารอัตราค่าไฟ](https://pwp.cityofpasadena.net/wp-content/uploads/2026/11/Electric-Utility-Rate-Resolution-10184-1.pdf)
- **วิธีสำหรับ MVP:** จัดทำ CSV จากอัตราอ้างอิงที่ตรวจสอบแล้ว พร้อมเก็บที่มาและเวอร์ชัน แล้วให้ Airflow อ่านไฟล์อัตโนมัติ; ระยะถัดไปจึงดึงจาก API โดยตรง
- **ฟิลด์ที่เสนอ:** tariff_id, site_id, effective_from, effective_to, rate_usd_per_kwh, rate_type, source_url, version, ingested_at
- **ความถี่:** ตรวจไฟล์หรือ API วันละครั้ง; มีการเปลี่ยนแปลงเมื่ออัตราใหม่มีผล ไม่ได้หมายความว่าอัตราจะเปลี่ยนทุกวัน
- **ปริมาณ:** เป้าหมาย 10–100 แถวสำหรับทดสอบเวอร์ชันและช่วงมีผลจริง/สมมติ แยกรายการ scenario จากรายการที่มาจากเอกสารจริง
- **ข้อจำกัด:** ยังไม่ได้ยืนยัน tariff ที่ Caltech จ่ายจริงหรืออัตราประวัติศาสตร์ที่ตรงกับช่วงข้อมูล ใช้ flat-rate scenario ที่ระบุชัดเจนเพื่อเปรียบเทียบต้นทุน หากพบ tariff ตามช่วงเวลาจริงจึงใช้ช่วงวันที่ของ tariff ที่ถูกต้อง ไม่ใช้นำค่าไฟปี 2026 ไปกล่าวว่าเป็นต้นทุนจริงของ session ปี 2019
- **ไม่นับ** demand charge, fixed charge, tax, losses หรือรายได้จากลูกค้า; ไม่ใช่การคำนวณใบแจ้งหนี้จริง หากต้องการ TOU ที่แม่นยำควรแยกปริมาณ kWh ตามช่วงเวลาจ่ายไฟจริง ซึ่งอยู่นอก MVP นี้

## 5. Data Profiling เบื้องต้น: แผนและ Issue Log

ยังไม่ได้ดาวน์โหลดหรือรัน profiling จริง ตารางนี้เป็นแผนตรวจสอบ ไม่ใช่ผลการวัด

| ประเด็นที่ตรวจ | วิธีจัดการเมื่อพบ |
|---|---|
| session_id ซ้ำ/หาย | ตรวจ uniqueness และ not null; deduplicate ตามเวอร์ชันล่าสุดหรือกักข้อมูลที่ไม่มี ID |
| เวลาเริ่ม/สิ้นสุดไม่ถูกต้อง | ตรวจว่าถอดปลั๊กไม่เกิดก่อนเสียบปลั๊ก; quarantine |
| timezone ไม่ตรงกัน | แปลงเวลา UTC ให้สอดคล้องกัน แล้วคำนวณชั่วโมงท้องถิ่น |
| พลังงานติดลบหรือไม่ใช่ตัวเลข | ตรวจ kWh ≥ 0; quarantine |
| done_charging_time หายหรือผิดลำดับ | เก็บ session ถ้าฟิลด์หลักถูกต้อง แต่ตัดออกจาก KPI idle time และรายงานจำนวน |
| อัตราค่าไฟหาย/ช่วงมีผลซ้อนกัน | ตรวจช่วง effective_from/effective_to และความเป็นเอกลักษณ์; flag ต้นทุนที่ไม่สามารถคำนวณ |
| มีข้อมูลมาช้าหรือแก้ไขข้อมูลเดิม | ใช้ upsert และ watermark จาก change_seq; คำนวณ mart เฉพาะช่วงข้อมูลที่ได้รับผล |

ข้อมูลจำลองสำหรับทดสอบ: สร้าง test cases เช่น session ซ้ำ, ค่า null, timestamp ผิดลำดับ และการแก้ไข kWh หลังนำเข้า แล้วบันทึกเหตุการณ์ไว้เพื่อวัด DQ

## 6. ร่างสถาปัตยกรรม

```mermaid
flowchart TD
  A["ACN-Data: JSON"] -->|"replay script"| B["PostgreSQL OLTP"]
  C["Electricity tariff CSV / API"] -->|"ingestion"| D["MinIO Bronze"]
  B -->|"incremental extract"| D
  D -->|"validate / clean / deduplicate"| E["MinIO Silver"]
  E -->|"transform / join tariff"| F["MinIO Gold"]
  E -->|"invalid records"| Q["Quarantine + issue log"]
  F -->|"load / upsert"| G["Warehouse: Star Schema"]
  G -->|"aggregate"| H["Data Mart"]
  H -->|"query"| I["Dashboard"]
  J["Apache Airflow"] -.->|"schedule and monitor"| B
  J -.->|"orchestrate tasks"| D
  J -.->|"orchestrate tasks"| G
```

- Bronze: เก็บ raw extract แยกตาม source และ ingestion date (Parquet พร้อม metadata)
- Silver: ทำความสะอาด จัดรูปแบบ UTC/local time และ deduplicate; เก็บผล DQ
- Gold: เตรียมข้อมูล session ที่พร้อมใช้ พร้อมค่าไฟอ้างอิงตาม site/date/scenario
- Warehouse: จัดเก็บ fact/dimension และใช้ data mart สำหรับ Dashboard
- Docker Compose: ใช้ DPA Course Stack ตามที่อาจารย์กำหนด; ชื่อ warehouse และเครื่องมือ dashboard ยึดตาม stack ใน Lab

### Incremental Load & Idempotency

1. เริ่มจากโหลดข้อมูลประวัติส่วนแรกเข้า OLTP
2. สคริปต์ replay ทยอยเพิ่มหรือแก้ไข session ตามลำดับ event time โดยสร้าง change_seq ใหม่ทุกครั้ง
3. Airflow อ่าน change_seq ที่มากกว่า watermark ล่าสุด โดยบันทึกขอบบนของ batch
4. ตรวจสอบและแปลงข้อมูลจาก Bronze → Silver → Gold
5. Upsert ตาม session ID ใน warehouse และสร้างสรุปใหม่เฉพาะ partition ที่ได้รับผล
6. บันทึก watermark หลัง batch สำเร็จเท่านั้น; retry ต้องไม่เพิ่ม session ซ้ำ
7. หากข้อมูลค่าไฟเปลี่ยน ให้คำนวณต้นทุนใหม่เฉพาะ session ที่อยู่ใน site และช่วงมีผลที่เกี่ยวข้อง

## 7. Star Schema และ Data Mart

**Fact_Charging_Session** — grain: 1 แถวต่อ session ล่าสุด

- session_id (unique), station_key, site_key, start_date_key, start_time_key, reference_tariff_key (อาจไม่พบ)
- kwh_delivered, occupied_seconds, post_charge_idle_seconds, estimated_energy_cost_usd
- source_change_seq

| Dimension | ข้อมูล |
|---|---|
| dim_date | วันที่ วันในสัปดาห์ เดือน ปี |
| dim_time | ชั่วโมง นาที ช่วงเวลา |
| dim_site | site_id, timezone |
| dim_station | station_id, cluster_id, site_id |
| dim_tariff | tariff_id, effective dates, flat reference rate, scenario, source |

สำหรับเวลา occupied hours ให้แบ่ง session ตามวันในขั้นตอนสร้าง mart เพื่อไม่ให้ยอดของวันผิดเมื่อ session ข้ามเที่ยงคืน ส่วน energy และต้นทุนของ MVP จัดกลุ่มตามวันเริ่ม session ไม่อ้างว่าเป็นการวัดพลังงานที่จ่ายในแต่ละวันจริง

**Data Mart:** mart_daily_station_performance — ระดับเครื่องชาร์จ × วัน มีจำนวน session ที่เริ่มในวันนั้น kWh, occupied hours (แบ่งตามวัน), estimated cost, idle metrics และ DQ coverage; หากใช้หลาย scenario ให้เพิ่ม scenario เป็นส่วนหนึ่งของ grain ของ mart ต้นทุน ไม่รวมยอดข้าม scenario

**Dashboard:** จำนวน session / total kWh / estimated energy cost / average idle time / ชั่วโมงเริ่มใช้งานสูงสุด / เปรียบเทียบเครื่องชาร์จ / data freshness และจำนวนข้อมูลผิดพลาด

## 8. ข้อกำหนดความสดและการทำงาน

| ข้อกำหนด | เป้าหมายทดลอง (ยังไม่ใช่ผลวัด) |
|---|---|
| Charging data freshness | mart อัปเดตภายใน 10 นาทีหลัง OLTP เปลี่ยนแปลง ในโหมดทดสอบที่ตั้งรอบ 5 นาที |
| Tariff freshness | ตรวจการเปลี่ยนแปลงวันละครั้ง |
| ประวัติ | เริ่มเลือกช่วงย้อนหลัง 6–12 เดือนตามความพร้อมข้อมูล |
| Data Quality | อย่างน้อย 5 กฎ พร้อม quarantine/flag และ issue log |
| Security | เก็บ API key ใน .env; ไม่ commit รหัสลับ; ไม่เก็บข้อมูลผู้ใช้ที่ไม่จำเป็น |
| การกู้คืน | ทดลอง rerun batch เดิมและ retry หลังความล้มเหลว |

## 9. เหตุผลการเลือกแนวทางและการวัดประสิทธิภาพ

| ทางเลือก | วิธีที่เลือกสำหรับ MVP | เหตุผล |
|---|---|---|
| Batch vs Streaming | Micro-batch | ข้อมูลสามารถอัปเดตตามรอบเวลา ไม่จำเป็นต้องทำ real-time ระดับวินาที |
| Full vs Incremental | Incremental | ลดการอ่านข้อมูลเดิมทุกครั้ง และรองรับการแก้ไข |
| CSV vs Parquet | Parquet ใน Lake | เหมาะกับการเลือกคอลัมน์และวิเคราะห์ข้อมูลเชิงตาราง |
| ETL vs ELT | เก็บ raw ก่อน แล้ว transform ตาม zone | ตรวจสอบข้อมูลดิบย้อนหลังและแยก DQ/ธุรกิจได้ |
| Partitioned vs Unpartitioned | Partition ตามวันที่ที่ใช้ค้นหาและประมวลผลจริง | ลดการ scan เมื่อ query แบบจำกัดช่วงเวลา (ต้องทดลอง) |

**Benchmark ตามโจทย์อย่างน้อย 2 คู่**

| คู่เปรียบเทียบ | การทดลอง |
|---|---|
| Full Rebuild vs Incremental Upsert | ใช้ snapshot ตั้งต้นเดียวกัน แล้วเพิ่ม/แก้ไขชุดข้อมูลเท่ากัน; ตรวจว่าผลลัพธ์สุดท้ายตรงกัน |
| Parquet ไม่ partition vs partition ตามวันที่ | ใช้ข้อมูลและ query เดียวกัน เช่น รายงาน 7 วัน; ควบคุมรูปแบบไฟล์และสภาวะการทดลอง |

วัดอย่างน้อย 3 ตัวชี้วัด: เวลา execution, จำนวนแถว/bytes ที่อ่าน, CPU หรือ memory peak; เสริมด้วยความถูกต้องของยอดรวมและจำนวนข้อมูลซ้ำเมื่อ rerun ทำซ้ำอย่างน้อย 3 รอบและรายงานค่ากลาง พร้อมสเปกเครื่องและขนาดข้อมูลจริง

## 10. แผนงานตาม Milestone และแบ่งหน้าที่

| Milestone | คาบ | ผลลัพธ์ | ผู้รับผิดชอบหลัก (เสนอ) |
|---|---:|---|---|
| M1 | 4 | Proposal PDF ไม่เกิน 6 หน้า (ไม่รวมภาคผนวก): requirements, KPI, data profiling, architecture, star schema, decision table | ทุกคน; ผู้ประสานงานรวบรวม |
| M2 | 9 | Ingestion + Bronze/Silver บน Docker Compose และวิดีโอ ≤ 5 นาที | สมาชิก 1–2 |
| M3 | 12 | DAG ครบถึง Warehouse/Mart และ DQ | สมาชิก 3–4 |
| M4 | 14 | นำเสนอ 15 นาที + ถามตอบรายบุคคล 5 นาที + live demo | ทุกคน; สมาชิก 5 ดูแล dashboard |
| Final | 15 | รายงานเต็มและ zip course-stack ที่รันด้วยคำสั่งวิชาได้ | ทุกคน; สมาชิก 6 (ถ้ามี) ดู benchmark |

หากมี 5 คน ให้แบ่งงาน performance evaluation ร่วมกัน ทุกคนต้องอธิบายระบบทั้งหมดได้

## 11. Checklist ก่อนคาบที่ 3

- [ ] รวมกลุ่ม 5–6 คน ตั้งชื่อและเลือกผู้ประสานงาน
- [ ] ส่ง Google Form รายชื่อกลุ่มตามกำหนดของรายวิชา
- [x] ร่างหัวข้อ EV Charging พร้อมผู้ใช้และคำถามธุรกิจเกิน 3 ข้อ
- [ ] เลือกหัวข้อสำรองเพิ่มเติม 1–2 หัวข้อให้ครบตามโจทย์ (ดูด้านล่าง)
- [ ] ดาวน์โหลดข้อมูล ACN-Data ตัวอย่าง และเปิดตรวจฟิลด์จริง
- [ ] ตรวจสิทธิการใช้ข้อมูลและตรวจว่าหาอัตราค่าไฟอ้างอิงที่เหมาะสมได้
- [ ] นับจำนวนแถว ขนาดไฟล์ ช่วงวัน และตรวจ DQ จริง พร้อมบันทึก issue log
- [ ] นำทางเลือกพร้อมแหล่งข้อมูลไปคุยกับอาจารย์ในคาบที่ 3

### หัวข้อสำรองเพื่อให้ครบ 2–3 ทางเลือก (ยังไม่ได้เลือกแทนหัวข้อหลัก)

| โดเมน | ผู้ใช้ปลายทาง | คำถามธุรกิจ 3 ข้อ | แหล่งข้อมูล |
|---|---|---|---|
| Cloud Cost Analytics | FinOps / IT Manager | บริการใดมีต้นทุนสูงที่สุด? ต้นทุนเปลี่ยนแปลงตามเดือนอย่างไร? บัญชีหรือโครงการใดมีค่าใช้จ่ายสูงกว่าค่าเฉลี่ยย้อนหลัง? | [FOCUS Sample Data](https://github.com/FinOps-Open-Cost-and-Usage-Spec/FOCUS-Sample-Data) replay เข้า OLTP + [AWS Price List](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/using-the-aws-price-list-bulk-api-fetching-price-list-files-manually.html) |
| NYC Taxi & Weather Analytics | Operations Manager / Transport Planner | ช่วงใดมีการเดินทางมากที่สุด? พื้นที่ใดมีจำนวนเที่ยวสูงที่สุด? ปริมาณเที่ยวสัมพันธ์กับฝนอย่างไร? | [NYC TLC Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) replay เข้า OLTP + [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) |

ทั้งสองหัวข้อเป็นตัวเลือกเผื่อปรึกษาอาจารย์ ไม่ใช่ขอบเขตของโครงงาน EV Charging และยังต้องดาวน์โหลดตรวจข้อมูลจริง

## 12. คำถามที่ควรนำไปปรึกษาอาจารย์

1. อนุญาตให้ใช้ข้อมูล ACN-Data ย้อนหลัง replay ผ่าน PostgreSQL OLTP ตามแผนหรือไม่?
2. อนุญาตให้ใช้ flat-rate scenario อ้างอิงจากเอกสารค่าไฟ โดยระบุว่าเป็นต้นทุนประมาณการแทนต้นทุนจริงของ Caltech หรือไม่?
3. ปริมาณข้อมูลจริงที่กลุ่มดาวน์โหลดได้เพียงพอสำหรับ benchmark หรือควรขยายหลายช่วงเวลา?
4. ให้ใช้เครื่องมือ warehouse/dashboard ตาม Course Stack รุ่นใด และมีข้อกำหนดการรันเพิ่มเติมหรือไม่?

## 13. เอกสารอ้างอิง

- โจทย์รายวิชา 06026239 Data Pipeline Architecture, ครั้งที่ 2 โจทย์โครงงานกลุ่ม.pdf (เอกสารที่ผู้สอนให้)
- [ACN-Data — Caltech](https://ev.caltech.edu/dataset) — ข้อมูลต้นทาง ฟิลด์ และวิธีดาวน์โหลด
- Lee, Z. J., Li, T., & Low, S. H. (2019). [ACN-Data: Analysis and Applications of an Open EV Charging Dataset](https://authors.library.caltech.edu/records/yvh76-f6d35).
- [OpenEI Utility Rate Database API Documentation](https://openei.org/services/doc/rest/util_rates/?version=7) — แหล่งอัตราค่าไฟอ้างอิง
- [City of Pasadena: Electric Utility Rate Resolution](https://pwp.cityofpasadena.net/wp-content/uploads/2026/11/Electric-Utility-Rate-Resolution-10184-1.pdf) — ตัวอย่างเอกสารอัตราค่าไฟ (ต้องตรวจช่วงมีผลและประเภทผู้ใช้)
