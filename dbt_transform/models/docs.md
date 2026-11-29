{% docs doc_is_aggregate %}
Cờ phân biệt thực thể tổng hợp của World Bank (79 thực thể như World, khu vực địa lý, nhóm thu nhập) với 217 quốc gia thật.
- `true`: Thực thể tổng hợp (Aggregates, `region_id = 'NA'`).
- `false`: Quốc gia độc lập.
**Lưu ý BI:** Luôn lọc `is_aggregate = false` trước khi `SUM()` hoặc `AVG()` giữa các quốc gia để tránh cộng trùng.
{% enddocs %}

{% docs doc_is_additive %}
Cờ xác định chỉ số có thể cộng dồn giữa các quốc gia hay không.
- `true`: Chỉ số tuyệt đối cộng được (ví dụ: GDP hiện hành `NY.GDP.MKTP.CD`, dân số `SP.POP.TOTL`).
- `false`: Chỉ số dạng phần trăm (`%`), tỉ số, bình quân đầu người hoặc điểm chỉ số (index) — không được cộng trực tiếp.
{% enddocs %}

{% docs doc_weighting_factor %}
Trọng số chia đều theo chuẩn Bridge Table của Kimball (`1.0 / số chủ đề của chỉ số`), dùng để phân bổ số liệu theo chủ đề mà không bị đếm trùng (tổng `SUM(weighting_factor)` trên toàn bộ bảng luôn bằng đúng 500 chỉ số).
{% enddocs %}

{% docs doc_action_taken %}
Hành động hệ thống Data Quality đã thực hiện cho dòng dữ liệu bất thường:
- `RECOVERED_IN_SILVER`: Lỗi từ nguồn Bronze nhưng tầng Silver đã tự khắc phục thành công (ví dụ: map `country_iso2` sang `HIC/LIC/LMC/UMC/INX`).
- `QUARANTINED`: Dòng lỗi không thể cứu, bị cách ly khỏi luồng dữ liệu sạch.
- `FLAGGED`: Cảnh báo bất thường nghiệp vụ ở tầng Gold.
- `TEST_ALERT`: Cảnh báo hoặc lỗi từ `dbt test` được hook `on-run-end` tự động ghi nhận.
{% enddocs %}

{% docs doc_quality_tier %}
Phân hạng chất lượng độ phủ dữ liệu dựa trên tỉ lệ NULL giai đoạn từ năm 2000 trở đi:
- `High`: ≤ 15% NULL
- `Medium`: > 15% đến ≤ 30% NULL (đạt ngưỡng chất lượng đề ra)
- `Low`: > 30% đến ≤ 60% NULL
- `Sparse`: > 60% NULL
{% enddocs %}
