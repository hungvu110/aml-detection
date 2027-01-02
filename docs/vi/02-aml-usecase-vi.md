<!--
Xuat tu Claude Docs. Cong thuc da doi sang dang $$...$$ nen hien duoc o
GitHub, VS Code (Markdown Preview Enhanced), Obsidian, Typora.

Muon ra PDF hoac HTML co cong thuc va anh:
  pandoc "02-aml-usecase-vi.md" -o out.pdf --pdf-engine=xelatex -V mainfont="Arial" --toc
  (neu bao thieu font: doi Arial thanh "DejaVu Sans" hoac "Segoe UI")
  pandoc "02-aml-usecase-vi.md" -o out.html --mathjax --standalone --toc
Chay lenh trong dung thu muc chua ca file md lan thu muc images/.
-->

# AML Transaction Monitoring — Giải thích nghiệp vụ, chỉ số và use case

Dec 3, 2026 · @Hung Vu

## Tổng quan quy trình AML

AML (Anti-Money Laundering, phòng chống rửa tiền) là quy trình ngân hàng dùng để phát hiện tiền bất hợp pháp đi qua hệ thống của mình và báo cáo cho cơ quan chức năng. Tài liệu này chỉ giữ **6 use case quan trọng nhất**, và chỉ chọn những use case làm được hoàn toàn với dataset miễn phí.

![quy trình AML · 5 bước, 1 vòng phản hồi](../images/usecase-01-quy-trinh-aml.png)

*Hình: quy trình AML · 5 bước, 1 vòng phản hồi*

Điểm khác biệt lớn nhất với credit lifecycle: AML không dự báo một con số cho từng khách, mà sinh ra **cảnh báo để con người xem xét**. Mỗi cảnh báo tốn công điều tra, nên bài toán thật là bắt được nhiều giao dịch rửa tiền nhất với ít cảnh báo sai nhất. Dataset tổng hợp có nhãn đầy đủ nên bạn đo được điều này, việc mà ngân hàng thật cũng khó làm.

Rửa tiền thường đi qua ba giai đoạn, và mỗi use case nhắm vào một hoặc nhiều giai đoạn:

| Giai đoạn | Ý nghĩa | Ví dụ trong kịch bản của X |
| --- | --- | --- |
| Placement (đưa tiền vào) | Đưa tiền bẩn vào hệ thống ngân hàng | X nộp tiền mặt 9 lần dưới ngưỡng |
| Layering (phân lớp) | Chuyển qua nhiều tài khoản để xoá dấu vết nguồn gốc | X → M1, M2, M3 → Y → nước ngoài |
| Integration (hợp thức hoá) | Đưa tiền trở lại dưới dạng có vẻ hợp pháp | Tiền về lại X với nội dung "hoàn tiền hợp đồng" |

### 6 use case được chọn

| Use case | Câu hỏi trả lời | Vì sao chọn | Nguồn · Chế độ |
| --- | --- | --- | --- |
| UC1 Chấm điểm rủi ro khách hàng | Khách nào cần giám sát chặt hơn | Đầu vào cho mọi bước sau, dữ liệu có sẵn | Chỉ AMLGentex · rule (bảng điểm có phiên bản) |
| UC2 Sàng lọc cấm vận và PEP | Khách hoặc đối tác có trong danh sách cấm không | Bắt buộc ở mọi ngân hàng, có danh sách công khai miễn phí | Cả hai nguồn · rule (khớp tên mờ, không phải ML) |
| UC3 Giám sát giao dịch theo rule | Giao dịch nào vượt ngưỡng hoặc có hành vi bất thường | Lõi của mọi hệ thống AML, thuần batch | Cả hai · rule (ngưỡng riêng cho từng nguồn) |
| UC4 Phát hiện pattern trên đồ thị | Có mạng lưới chuyển tiền đáng ngờ không | Dataset có nhãn pattern để đối chiếu, kỹ thuật đáng học nhất | Cả hai · thuật toán đồ thị, không phải ML |
| UC5 Quản lý cảnh báo và hồ sơ | Điều tra viên xem gì trước | Đây là serving layer chính của AML | Chỉ AMLGentex · rule để gộp case, ML (M1) để xếp hạng |
| UC6 Đo hiệu quả và tinh chỉnh ngưỡng | Rule nào đáng giữ, ngưỡng nào hợp lý | Làm được nhờ nhãn đầy đủ, ít hệ thống thật làm tốt | Cả hai · thống kê + ML (M1–M4, đánh giá chéo miền) |

Bỏ ra so với danh sách 10 use case trước: mô hình ML chấm điểm (gộp vào UC6 như phần mở rộng), hồ sơ điều tra toàn cảnh và báo cáo STR (gộp vào UC5).

## Kịch bản xuyên suốt: mạng tài khoản của X

Mọi ví dụ trong tài liệu dùng một mạng rửa tiền giả định do X điều khiển, xen giữa hàng triệu giao dịch bình thường. Các con số, tên và ngưỡng đều là giả định để minh hoạ.

| Đối tượng | Vai trò |
| --- | --- |
| X | Chủ mưu, có 900 triệu VND tiền bất hợp pháp cần "làm sạch" |
| M1, M2, M3 | Ba tài khoản trung gian (money mule), mở trong cùng tuần, cùng một địa chỉ |
| Y | Tài khoản công ty vỏ bọc, nhận tiền cuối chuỗi |
| B | Khách hàng bình thường, lương 25 triệu/tháng, dùng để so sánh |

Diễn biến trong 7 ngày nghiệp vụ, từ 02/03 đến 08/03/2026:

| Ngày | Giao dịch | Dấu hiệu |
| --- | --- | --- |
| 02/03 | X nộp tiền mặt vào tài khoản của X 10 lần, mỗi lần 90 triệu VND | Structuring: mỗi lần dưới ngưỡng báo cáo 100 triệu (ngưỡng giả định) |
| 03/03 | X chuyển 300 triệu cho mỗi tài khoản M1, M2, M3 | Fan-out: một nguồn rải ra nhiều đích |
| 04/03 | M1, M2, M3 mỗi tài khoản chuyển 290 triệu cho Y trong vòng 2 giờ | Fan-in, tiền vào rồi ra ngay (pass-through) |
| 06/03 | Y chuyển 850 triệu ra nước ngoài, về một công ty liên quan đến X | Chuyển đến khu vực rủi ro cao |
| 08/03 | Công ty đó chuyển 800 triệu ngược về tài khoản X, ghi "hoàn tiền hợp đồng" | Cycle: tiền quay vòng về chủ ban đầu |

Một lưu ý về ngày 06/03: dấu hiệu "chuyển đến khu vực rủi ro cao" là thật trong đời thực nhưng **không phát hiện được với hai dataset này**, vì cả AMLGentex lẫn IBM đều không có cột quốc gia. Giao dịch đó vẫn bị bắt, nhưng bởi R2 (tiền vào ra nhanh trên tài khoản Y) và bởi UC4 (nó là một cạnh của chu trình), chứ không phải bởi một rule địa lý. Đây là lý do rule R4 từng bị bỏ khỏi phạm vi. Phát hiện sau đó làm hẹp lại kết luận: tên ngân hàng trong `HI-Large_accounts.csv` của IBM có mang quốc gia với phần lớn ngân hàng ngoài Mỹ, nên tín hiệu địa lý tồn tại một phần ở phía IBM. R4 vẫn nằm ngoài phạm vi cho tới khi đo được độ phủ trên file thật.

Cùng tuần đó, B nhận lương 25 triệu, trả thẻ 6 triệu, chuyển cho người thân 5 triệu: không có dấu hiệu nào.

Hệ thống AML cần làm được bốn việc với kịch bản này: phát hiện từng dấu hiệu (rule và đồ thị), gom các cảnh báo về cùng một hồ sơ X, để điều tra viên xác nhận và lập báo cáo, rồi dùng kết quả đó đánh giá rule nào đã bắt đúng.

## Thuật ngữ và ký hiệu

Thuật ngữ chia thành ba nhóm: khách hàng, hành vi đáng ngờ (typology), và quy trình xử lý cảnh báo.

### Khách hàng và sàng lọc

| Thuật ngữ | Viết tắt / tên tiếng Anh | Ý nghĩa | Ví dụ |
| --- | --- | --- | --- |
| Nhận biết khách hàng | KYC (Know Your Customer) | Thu thập và xác minh danh tính, nghề nghiệp, nguồn tiền của khách khi mở tài khoản | M1, M2, M3 khai cùng một địa chỉ lúc mở tài khoản |
| Thẩm định khách hàng | CDD / EDD (Customer / Enhanced Due Diligence) | CDD là mức kiểm tra thông thường. EDD là kiểm tra tăng cường cho khách rủi ro cao | Y là công ty chuyển tiền ra nước ngoài nhiều, cần EDD |
| Xếp hạng rủi ro khách hàng | CRR (Customer Risk Rating) | Điểm hoặc mức (thấp, trung bình, cao) quyết định giám sát khách chặt đến đâu | B: thấp. Y: cao |
| Người có ảnh hưởng chính trị | PEP (Politically Exposed Person) | Người giữ chức vụ công quan trọng và người thân của họ. Không bị cấm, nhưng phải EDD |  |
| Danh sách cấm vận | Sanctions list | Danh sách cá nhân, tổ chức bị cấm giao dịch (Liên Hợp Quốc, Mỹ, EU…) | Nếu công ty nhận tiền của Y có trong danh sách, giao dịch phải bị chặn |
| Khu vực rủi ro cao | High-risk jurisdiction | Quốc gia có hệ thống chống rửa tiền yếu, thường lấy từ danh sách đen và xám của FATF | Y chuyển 850 triệu tới một quốc gia thuộc danh sách xám |
| Khớp tên mờ | Fuzzy name matching | So tên gần đúng để bắt các cách viết khác nhau của cùng một người | "Nguyen Van An" so với "Nguyen V. An" |

### Hành vi đáng ngờ (typology)

| Thuật ngữ | Ý nghĩa | Ví dụ trong kịch bản của X |
| --- | --- | --- |
| Typology | Một mẫu hành vi rửa tiền đã được biết đến. Mỗi rule hoặc pattern nhắm vào một hoặc vài typology | Cả năm dòng dưới |
| Structuring (smurfing) | Chia nhỏ giao dịch để mỗi lần đều dưới ngưỡng phải báo cáo | 10 lần nộp, mỗi lần 90 triệu |
| Fan-out | Một tài khoản chuyển tiền ra nhiều tài khoản trong thời gian ngắn | X → M1, M2, M3 |
| Fan-in | Nhiều tài khoản chuyển tiền về một tài khoản | M1, M2, M3 → Y |
| Scatter-gather | Fan-out rồi fan-in: tiền tản ra rồi gom lại ở một đích khác | X → M1, M2, M3 → Y |
| Pass-through (rapid movement) | Tiền vào tài khoản rồi ra gần hết trong thời gian ngắn, số dư gần như bằng 0 | M1 nhận 300 triệu, chuyển đi 290 triệu trong 2 giờ |
| Cycle (round-tripping) | Tiền đi qua chuỗi tài khoản rồi quay về nguồn ban đầu | X → M → Y → nước ngoài → X |
| Money mule | Tài khoản chỉ dùng để trung chuyển tiền cho người khác | M1, M2, M3 |

### Quy trình xử lý cảnh báo

| Thuật ngữ | Viết tắt / tên tiếng Anh | Ý nghĩa | Ví dụ |
| --- | --- | --- | --- |
| Giám sát giao dịch | TM (Transaction Monitoring) | Chạy rule và mô hình trên giao dịch để tìm dấu hiệu đáng ngờ, thường batch hằng ngày | Chạy cuối ngày 02/03 cho toàn bộ giao dịch ngày đó |
| Rule / kịch bản | Rule, scenario | Một điều kiện cụ thể kèm ngưỡng và cửa sổ thời gian | "Nộp tiền mặt từ 5 lần trở lên trong 24 giờ, mỗi lần từ 80 đến dưới 100 triệu" |
| Cảnh báo | Alert | Bản ghi sinh ra khi một rule khớp. Một khách có thể có nhiều alert | X có 3 alert từ 3 rule khác nhau |
| Hồ sơ | Case | Nhóm các alert liên quan để điều tra một lần | 1 case cho cả mạng X, M1–M3, Y |
| Cảnh báo sai | False positive (FP) | Alert bắt nhầm giao dịch hợp pháp | B bị bắt vì chuyển tiền mua nhà một lần lớn |
| Bỏ sót | False negative (FN) | Giao dịch rửa tiền không bị bắt | Chuyển khoản 08/03 về X không khớp rule nào |
| Báo cáo giao dịch đáng ngờ | STR / SAR (Suspicious Transaction / Activity Report) | Báo cáo gửi cơ quan chức năng khi điều tra xác nhận đáng ngờ. Ở Việt Nam gửi đến đơn vị phòng chống rửa tiền của Ngân hàng Nhà nước | Case của X được lập STR |
| Kiểm tra trên và dưới ngưỡng | ATL / BTL (Above / Below The Line) testing | Thử nâng hoặc hạ ngưỡng rule để xem bắt thêm hay mất bao nhiêu ca đúng | Hạ ngưỡng từ 80 xuống 70 triệu thì bắt thêm bao nhiêu |
| Nhãn | Label | Kết luận đúng hay sai của một alert. Dataset tổng hợp có sẵn nhãn cho từng giao dịch | Cột Is Laundering trong dataset IBM |

## Chỉ số và công thức

Mọi chỉ số đo hiệu quả AML đều xuất phát từ một bảng 2×2: alert có bắt hay không, và giao dịch có thật sự là rửa tiền hay không. Các số dưới đây là giả định cho một ngày nghiệp vụ có 100.000 giao dịch, trong đó 120 giao dịch thật sự là rửa tiền (khoảng 0,12%, gần với tỷ lệ trong dataset IBM).

|  | Thật sự rửa tiền | Thật sự bình thường | Tổng |
| --- | --- | --- | --- |
| Có alert | TP = 60 | FP = 440 | 500 |
| Không alert | FN = 60 | TN = 99.440 | 99.500 |
| Tổng | 120 | 99.880 | 100.000 |

TP (true positive) là bắt đúng, FP là bắt nhầm, FN là bỏ sót, TN là bỏ qua đúng.

| Chỉ số | Công thức | Ví dụ | Ý nghĩa nghiệp vụ |
| --- | --- | --- | --- |
| Precision | TP / (TP + FP) | 60 / 500 = 12% | Trong 100 alert điều tra viên mở, 12 cái đáng ngờ thật. Precision thấp là lãng phí công điều tra |
| Recall | TP / (TP + FN) | 60 / 120 = 50% | Chỉ bắt được một nửa số giao dịch rửa tiền. Recall thấp là rủi ro pháp lý |
| Tỷ lệ cảnh báo sai | FP / (TP + FP) | 440 / 500 = 88% | Chính là 1 − precision. Các báo cáo ngành thường nói tỷ lệ này rất cao |
| Tỷ lệ alert | Số alert / số giao dịch | 500 / 100.000 = 0,5% | Dùng để ước lượng cần bao nhiêu điều tra viên |
| F1 | 2 × P × R / (P + R) | 2 × 0,12 × 0,5 / 0,62 = 0,19 | Gộp precision và recall thành một số để so sánh các phương án |
| Tỷ lệ alert thành STR | Số STR / số alert | 8 / 500 = 1,6% | Chỉ số ngân hàng thật hay theo dõi vì họ không có nhãn đầy đủ như dataset tổng hợp |

### Công thức

$$
Precision = \frac{TP}{TP + FP} = \frac{60}{500} = 0.12 \qquad Recall = \frac{TP}{TP + FN} = \frac{60}{120} = 0.50
$$

$$
F_1 = \frac{2 \times Precision \times Recall}{Precision + Recall} = \frac{2 \times 0.12 \times 0.50}{0.62} \approx 0.19
$$

### Đánh đổi khi đổi ngưỡng

Hạ ngưỡng rule thì bắt được nhiều hơn nhưng alert cũng tăng mạnh. Đây là bài toán của UC6. Ví dụ giả định với rule structuring:

| Ngưỡng dưới của mỗi lần nộp | Số alert | TP | Precision | Recall |
| --- | --- | --- | --- | --- |
| 90 triệu | 200 | 30 | 15% | 25% |
| 80 triệu | 500 | 60 | 12% | 50% |
| 70 triệu | 1.200 | 84 | 7% | 70% |

Từ 80 xuống 70 triệu, recall tăng 20 điểm phần trăm nhưng số alert tăng 2,4 lần. Chọn ngưỡng nào phụ thuộc số điều tra viên và mức rủi ro ngân hàng chấp nhận.

### Đo ở cấp nào

Cùng một hệ thống có thể đo ở ba cấp và cho ra số khác nhau:

- **Cấp giao dịch:** mỗi giao dịch một nhãn. Cả AMLGentex và IBM đều có sẵn nhãn ở cấp này, nhưng khác nghĩa: nhãn IBM có tính bắc cầu còn nhãn AMLGentex thì không, nên precision đo trên hai nguồn không so trực tiếp với nhau được.
- **Cấp tài khoản:** tài khoản có ít nhất một giao dịch rửa tiền thì tính là xấu. Gần với cách ngân hàng thật làm việc, vì điều tra viên xem theo khách.
- **Cấp pattern:** bắt được cả một mạng như X, M1–M3, Y hay chỉ bắt được vài mảnh. Dataset IBM có file pattern để đo cấp này.

Nên báo cáo cả cấp giao dịch và cấp tài khoản, và luôn ghi rõ đang đo ở cấp nào.

## Nhóm 1: Hiểu khách hàng và phát hiện (UC1–UC4)

Nhóm này biến dữ liệu khách hàng và giao dịch thành các tín hiệu đáng ngờ. UC1 và UC2 nhìn vào khách hàng, UC3 và UC4 nhìn vào giao dịch. Tất cả chạy batch mỗi ngày nghiệp vụ.

![nhóm phát hiện · UC1–UC4, 2 nguồn dữ liệu, 1 bảng alert thô](../images/usecase-02-nhom-phat-hien.png)

*Hình: nhóm phát hiện · UC1–UC4, 2 nguồn dữ liệu, 1 bảng alert thô*

Hạng rủi ro của UC1 không trực tiếp sinh alert mà dùng để hạ ngưỡng rule cho khách rủi ro cao ở UC3, và để xếp ưu tiên ở UC5.

### UC1. Chấm điểm rủi ro khách hàng

- **Mục đích:** chia khách thành rủi ro thấp, trung bình, cao để biết cần giám sát chặt đến đâu.
- **Đầu vào:** KYC của AMLGentex (tuổi, thu nhập khai báo, số dư ban đầu), tỷ trọng tiền mặt và giao dịch liên ngân hàng, lịch sử giao dịch. Không có yếu tố địa lý trong bảng điểm: AMLGentex không có quốc gia, và cột `city` của nó là thành phố tổng hợp chứ không phải quốc gia.
- **Bản rút gọn cho IBM (tuỳ chọn, không bật theo mặc định):** IBM có `entity_type` từ `Entity Name`, nên về nguyên tắc chấm được điểm theo loại hình khách hàng cộng với các yếu tố hành vi. Nhưng bảng điểm khi đó thiếu tuổi, thu nhập và số dư ban đầu, tức là một bảng điểm **khác**, và điểm của hai nguồn không so sánh trực tiếp với nhau được. Nếu chạy, phải đặt tên hạng riêng và không trộn vào ma trận đánh giá chéo 2×2.
- **Cách làm:** cộng điểm theo ba nhóm yếu tố. Hồ sơ (0–40): tuổi, thu nhập khai báo, số dư so với thu nhập. Kênh (0–30): tỷ trọng tiền mặt và tỷ trọng giao dịch liên ngân hàng. Hành vi (0–30): số đối tác, khối lượng giao dịch so với trung bình nhóm. Từ 60 điểm là cao, 30–59 trung bình (thang điểm và ngưỡng là giả định). Chạy lại mỗi ngày, lưu lịch sử thay đổi hạng.
- **Đầu ra:** bảng hạng rủi ro theo khách và ngày, kèm điểm từng nhóm yếu tố để giải trình.
- **Ví dụ:** Y khai thu nhập thấp nhưng nhận và chuyển đi số tiền gấp nhiều lần thu nhập, phần lớn bằng tiền mặt và qua ngân hàng khác: hồ sơ 35, kênh 25, hành vi 20, tổng 80, hạng cao. B chỉ giao dịch trong cùng ngân hàng với vài người quen, số tiền khớp với thu nhập: tổng 10, hạng thấp.
- **Lưu ý dữ liệu:** UC1 chỉ chạy trên AMLGentex. IBM không có cột KYC nào nên không chấm được điểm hồ sơ, và vì vậy cũng không có hạng rủi ro để rule R5 hạ ngưỡng. Trên IBM, UC1 bị tắt hẳn thay vì chạy với một nửa số yếu tố — chạy nửa vời thì điểm của hai nguồn không so sánh được với nhau.

**Đang chạy (01/01/2027): UC1 trên AMLGentex,** là task đầu tiên của DAG `detect_rules_amlgentex`, mỗi lần một tháng, ghi vào `gold.customer_risk_daily`. Các khoảng giá trị và số điểm nằm trong `reference/risk_scorecard.yaml`. Chúng được chọn theo phân bố của 10.000 khách hàng, không bao giờ theo nhãn.

- **Hồ sơ (0–40):** tuổi (dưới 25, hoặc từ 75), thu nhập khai báo, số dư ban đầu so với thu nhập. **Hành vi (0–30), trong 30 ngày:** số đối tác, và lượng tiền so với các khách có thu nhập tương tự (năm nhóm).
- **Bỏ tiền mặt, vì nó làm lộ đáp án.** Trong bộ mô phỏng của AMLGentex, chỉ người rửa tiền mới trả bằng tiền mặt: 871 giao dịch của 20 tài khoản. Cho điểm tiền mặt là dùng nhãn trá hình. Điều này đúng với mọi rule và mô hình trên nguồn này.
- **Nhóm kênh luôn bằng 0.** Bỏ tiền mặt thì chỉ còn chuyển khác ngân hàng, mà bộ này chỉ có một ngân hàng. Vì vậy điểm cao nhất là 70; ngưỡng vẫn là 60 và 30.
- **Kết quả năm 2025:** mỗi ngày khoảng 43 khách hạng HIGH (0,4%) và 1.320 khách MEDIUM (13%). Cả năm có 247 khách từng ở hạng HIGH.
- **Tên khách vẫn được đóng.** Tuổi, thu nhập và số dư ban đầu được chép sang `features.account_profile`, vì `silver.account_ext` chứa tên và `svc-detect` không được đọc.

### UC2. Sàng lọc danh sách cấm vận và PEP

- **Mục đích:** phát hiện khách hàng hoặc đối tác trùng tên với danh sách cấm vận hoặc PEP.
- **Đầu vào:** bản tải hàng loạt của OpenSanctions và danh sách tên khách hàng. Cả AMLGentex lẫn IBM đều không có tên thật, nên một job chạy một lần, với seed cố định, sinh tên và cấy tên từ OpenSanctions vào. Nhờ vậy bạn biết trước đáp án đúng để đo. UC2 chạy trên **cả hai nguồn**, mỗi nguồn một bảng đáp án riêng. Thiết kế đã chốt ngày 10/12/2026:
  - **AMLGentex:** mọi tài khoản nhận tên Faker; tên Faker vô tình giống danh sách (điểm khớp ≥ 0,85) bị sinh lại, để không có kết quả khớp thật nằm ngoài đáp án. **IBM:** giữ `Entity Name` gốc (dạng "Corporation #82502"), chỉ thay tên của thực thể được chọn; tên người cấy vào thực thể Individual, tên tổ chức vào các loại hình còn lại.
  - **Snapshot:** cấy và chấm điểm trên một snapshot cố định S0, chọn trước ngày bắt đầu mô phỏng, chỉ lấy thực thể còn trong danh sách suốt khoảng mô phỏng. Thêm một snapshot mới chỉ để minh hoạ việc sàng lọc lại khi danh sách thay đổi.
  - **Số lượng:** khoảng 500 tên mỗi nguồn. Với AMLGentex, tỷ lệ khách trùng danh sách vì vậy cao hơn thực tế nhiều; chấp nhận để đo recall ổn định theo từng kiểu biến dạng.
  - **Chọn tài khoản:** ngẫu nhiên, không phụ thuộc nhãn SAR, để mô hình không học được "trùng tên nghĩa là rửa tiền".
  - **Biến dạng tên:** `EXACT`, `TYPO` (sai 1–2 ký tự), `TOKEN_SWAP` (đảo thứ tự từ), `INITIAL` (viết tắt tên đệm), `TRANSLITERATION` (khác phiên âm, dấu), `ALIAS` (dùng một alias). Bảng đáp án ghi `planted_snapshot_date` và `perturbation_type`, để UC6 đo recall theo từng kiểu.
- **Cách làm:** chuẩn hoá tên (bỏ dấu, chữ thường, sắp xếp các từ). Chia nhóm (blocking) theo vài ký tự đầu để không phải so mọi cặp. Tính điểm giống nhau (ví dụ Jaro-Winkler). Từ 0,92 coi là khớp, 0,85–0,92 đưa người xem (ngưỡng giả định). Danh sách cập nhật thì phải sàng lọc lại toàn bộ khách cũ.
- **Đầu ra:** bảng kết quả khớp gồm khách, bản ghi trong danh sách, điểm, phiên bản danh sách. Khớp chắc chắn thành alert.
- **Ví dụ:** đối tác nhận tiền của Y được sinh tên "Global Trade Hldg Ltd", danh sách có "Global Trade Holding Limited". Sau chuẩn hoá điểm là 0,94, sinh alert.

**Cách chạy (30/12/2026).** DAG `screening`, bấm chạy tay: `load_watchlist` đưa bản danh sách ở landing vào `aml_shared.reference.watchlist_entity`, rồi sàng lọc từng nguồn vào `gold.screening_hit`. Những điểm khác phần trên, và lý do:

- **Danh sách:** người và tổ chức của OpenSanctions đang bị cấm vận hoặc là PEP, 745.000 thực thể với 1,13 triệu tên (bản ngày 10/12/2026). File gốc không được chép vào bảng: nó nặng 2,4 GiB và vẫn được ghim ở nơi sinh dữ liệu.
- **Không chia nhóm (blocking).** So 11.500 tên với cả danh sách mất khoảng 4 phút trên một nhân CPU, còn chia nhóm theo mấy ký tự đầu sẽ bỏ sót những tên khác nhau ở đúng chỗ đó. Trên 100.000 tên, job dừng lại và báo rằng cần chia nhóm.
- **Điểm giống nhau rất nhiễu.** Một họ tên lấy ngẫu nhiên có khoảng 200 tên trong danh sách đạt từ 0,85 và 5 tên đạt từ 0,92 (đo bằng tên bịa). Vì vậy mỗi tài khoản giữ mọi kết quả khớp, vì nhiều người trùng tên và người bị cấm vận có thể là bất kỳ ai trong số đó, nhưng chỉ giữ 5 kết quả cần xem xét gần nhất; `n_candidates` cho biết có tất cả bao nhiêu thực thể.
- **Ngưỡng** nằm trong `reference/screening.yaml`, có phiên bản. Đó là các ngưỡng ở trên, chưa tinh chỉnh; UC6 đo chúng bằng các tên đã cài.
- **IBM:** thực thể chỉ có số ("Corporation #82502") thì không có tên để sàng lọc nên được bỏ qua.
- Một kết quả có tài khoản và tên trong danh sách, không có tên khách hàng. Với kết quả khớp, hai tên gần như giống nhau, nên ai đọc `screening_hit` cũng biết gần đúng khách hàng đó tên gì: đó chính là điều việc sàng lọc tìm ra. `MATCH` trở thành cảnh báo ở UC5, `REVIEW` chuyển cho người xem.

### UC3. Giám sát giao dịch theo rule

- **Mục đích:** bắt các hành vi đã biết bằng điều kiện đơn giản, dễ giải thích với kiểm toán. Đây là lõi của hầu hết hệ thống AML thật.
- **Đầu vào:** giao dịch đã chuẩn hoá ở `silver.transaction` (loại thanh toán, số tiền đã quy đổi, cờ liên ngân hàng), hạng rủi ro từ UC1 nếu nguồn có, bảng cấu hình rule `aml_shared.config.rule_config`.
- **Cách làm:** tính tổng hợp theo tài khoản trong cửa sổ trượt (1, 7, 30 ngày), rồi so với ngưỡng trong bảng cấu hình. Ngưỡng lưu ngoài code và có phiên bản, để UC6 thử ngưỡng mới mà không sửa code. Mỗi alert lưu rule nào, phiên bản nào, biến thể nào, giá trị thực tế và danh sách giao dịch gây ra nó. Lưu ý về độ chi tiết thời gian: AMLGentex chỉ chính xác đến ngày (`ts_granularity = DAY`), nên mọi cửa sổ tính bằng giờ trên nguồn này phải làm tròn thành ngày; cột `ts_granularity` tồn tại để job tự biết điều đó thay vì âm thầm tính sai.
- **Đầu ra:** alert thô cấp tài khoản.

Bộ rule khởi đầu, ngưỡng là giả định, quy đổi theo đơn vị tiền của dataset khi làm thật:

| Rule | Điều kiện | Cửa sổ | Typology | Bắt được X không | Dataset dùng được |
| --- | --- | --- | --- | --- | --- |
| R1 Chia nhỏ tiền mặt | Từ 5 lần nộp tiền mặt, mỗi lần từ 80% đến dưới 100% ngưỡng báo cáo | 1 ngày (AMLGentex) · 24 giờ (IBM) | Structuring | Có, ngày 02/03 | AMLGentex, IBM |
| R2 Tiền vào ra nhanh | Tiền ra ≥ 90% tiền vào và tiền vào ≥ 200 triệu | 2 ngày (AMLGentex) · 48 giờ (IBM) | Pass-through | Có, M1–M3 ngày 04/03 | AMLGentex (biến thể balance), IBM (biến thể flow) |
| R3 Nhiều đối tác | Chuyển đến hoặc nhận từ ≥ 3 tài khoản mới | 1 ngày (AMLGentex) · 24 giờ (IBM) | Fan-out, fan-in đơn giản | Có, X ngày 03/03 và Y ngày 04/03 | AMLGentex, IBM |
| R4 Đối tác rủi ro cao | Chuyển đến hoặc nhận từ ngân hàng thuộc danh sách FATF, hoặc ngân hàng có `bank_category = CRYPTO_EXCHANGE` | 1 ngày | Khu vực rủi ro cao, phơi nhiễm tiền số | Không (X không giao dịch với nhóm này) | Chỉ IBM (cần `silver.bank`) |
| R6 Phân tán dài ngày | Từ 3 tài khoản mới gặp trong cửa sổ, mỗi tài khoản nhận một khoản lớn | 28 ngày | Phân tán trong nhiều tuần | Không | IBM |
| R7 Gom tiền (không dùng) | Từ 4 tài khoản mới gặp trong cửa sổ, mỗi tài khoản gửi vào một khoản lớn | 28 ngày | Gom tiền trong nhiều tuần | Không | IBM |
| R5 Khách rủi ro cao | Như R1–R3 nhưng ngưỡng hạ 30% nếu hạng UC1 là cao | Theo rule gốc | Kết hợp | Y bị bắt sớm hơn | Chỉ AMLGentex (cần hạng rủi ro của UC1) |

**Phần đang có (30/12/2026): R2 và R3 trên AMLGentex**, DAG `detect_rules_amlgentex`, mỗi lần chạy một tháng, cảnh báo ghi vào `gold.alert_raw`. Ngưỡng nằm trong `reference/rules.yaml`, một file của repo: pull request chính là bước duyệt ngưỡng, cho đến khi UC6 đề xuất ngưỡng và cần bảng `aml_shared.config.rule_config`. Đo trên dữ liệu thật, các rule khác bảng trên ở những điểm sau:

- **R1 không thể kích hoạt trên AMLGentex.** Không ai nộp tiền mặt vào: cả 871 giao dịch tiền mặt đều là tiền đi ra, và không giao dịch nào quá 1.118. R1 sẽ làm cùng IBM, nơi 10% giao dịch là tiền mặt.
- **Chỉ tính tiền chuyển giữa hai tài khoản.** Lương đến từ bên ngoài và chi tiêu hằng ngày đi ra bên ngoài; tính cả chúng thì R2 sinh 2.430 cảnh báo thay vì 177.
- **R2 không có biến thể theo số dư.** Trong AMLGentex, số dư thay đổi đúng bằng số tiền của từng giao dịch, nên số dư không nói thêm điều gì so với dòng tiền. Bảng `features.account_daily_agg_ext` không được dựng.
- **Ngưỡng đầu tiên:** R2 là 1.000 tiền vào (một lần chuyển có trung vị 594) và 90% ra trong 2 ngày; R3 là 3 đối tác mới trong một ngày. Ngưỡng được chọn theo số cảnh báo, khoảng một cảnh báo mỗi ngày cho 10.000 tài khoản, **không bao giờ nhìn vào nhãn**. Từ 01/01/2027, R2 có phiên bản thứ hai, do phép thử ngưỡng của UC6 chọn (ở dưới): 2.000 tiền vào và 90% ra trong 5 ngày. Phiên bản đầu vẫn chạy ở trạng thái `SHADOW`: cảnh báo của nó được đánh dấu `is_shadow` và vẫn được đo, còn UC5 bỏ qua chúng. Khi chưa có UC5, ai đọc thẳng `gold.alert_raw` thì lọc `is_shadow = false`.
- **R5 (01/01/2027) là hai rule, `R5_R2` và `R5_R3`:** R2 và R3 với quy mô hạ 30%, cho khách ở hạng HIGH vào **ngày hôm trước** (hạng của chính ngày đó đã tính cả số tiền gây ra cảnh báo). Cửa sổ và tỷ lệ của R2 giữ nguyên, và cái gì rule gốc đã báo thì không báo lại. `R5_R2` (1.400 tiền vào) thêm 16 cảnh báo trong năm 2025. `R5_R3` (2 đối tác mới, vì 3 hạ 30% là 2,1) sẽ thêm 189, bằng nửa số cảnh báo đang dùng, nên chạy ở trạng thái `SHADOW`. Kết quả đo cùng ngày: `R5_R2` đúng 2 trên 16 cảnh báo và bắt thêm một vụ rửa tiền (33 thay vì 32 trên 70); `R5_R3` đúng 6 trên 189. Cả hai được giữ nguyên.
- Các rule đọc thẳng giao dịch, nên ở đây không cần `features.account_txn_window_daily`. Bảng đó làm cùng mô hình xếp hạng.

**Từ 02/01/2027, IBM chạy** phiên bản 2 của R2 và R3, cùng với R4 và R6. R2: nhận từ 10.000 đô la qua ACH, chuyển đi 80 đến 125% số đó qua ACH, trong 35 ngày. R3: 4 người nhận mới qua ACH trong 7 ngày. Phần thử ngưỡng chọn chúng cùng nhau, có dùng nhãn, để bắt được nhiều vụ rửa tiền nhất trong giới hạn 1.200 cảnh báo mỗi ngày:

| | Cảnh báo mỗi ngày | HI-Large: số vụ, giao dịch rửa tiền | LI-Large: số vụ, giao dịch rửa tiền | Cảnh báo đúng, HI / LI |
| --- | --- | --- | --- | --- |
| Phiên bản 1, 01/08 đến 30/09 | 840 | 4,6%, 1,0% | 3,3%, 0,5% | 1,9% / 0,5% |
| **Phiên bản 2, cùng những ngày đó** | 1.034 | 68,2%, 20,2% | 49,5%, 7,0% | 33,1% / 9,3% |
| Phiên bản 1, 01/10 đến 05/11 | 262 | 4,3%, 1,0% | 3,2%, 0,4% | 8,2% / 1,5% |
| **Phiên bản 2, cùng những ngày đó, chỉ xem một lần** | 960 | 46,3%, 19,8% | 44,1%, 7,7% | 49,5% / 17,4% |

- **Kết quả giữ vững trên những ngày để dành.** Các vụ của HI-Large ở đó chỉ còn những giao dịch cuối của 514 vụ bắt đầu trước tháng 10, nên bắt được ít vụ hơn; tỷ lệ giao dịch rửa tiền bắt được thì vẫn như trước.
- **R1 chuyển sang chạy thử (`SHADOW`):** trong 97 ngày nó không có cảnh báo nào đúng. R4 không được thử.
- **Phần lớn mức tăng đến từ việc chỉ xét ACH và nhìn lại nhiều tuần.** ACH mang phần lớn giao dịch rửa tiền là do cách tạo dữ liệu. Trên thanh toán thật, kết quả sẽ thấp hơn.

- **R6 được dùng cùng chúng từ 02/01/2027:** 3 tài khoản mới gặp trong 28 ngày, mỗi tài khoản nhận từ 5.000 đô la qua ACH. R2 và R3 thấy được hình dạng của 62% số vụ HI-Large: không vụ gom tiền nào, và một phần ba số vụ phân tán, vì các vụ này kéo dài cả tháng. Có R6, cả ba bắt được 73,0 và 53,5% số vụ trên 01/08 đến 30/09, với 1.152 cảnh báo mỗi ngày. Trên 01/10 đến 05/11, riêng R6 tạo 55 cảnh báo mỗi ngày, 92 và 61% là đúng; cả ba cùng nhau thì chưa được đo ở đó.
- **R7 không được dùng.** Gom tiền từ nhiều người trông giống một cửa hàng: chỉ 29 và 9% cảnh báo của nó là đúng trên những ngày để dành. Chủ dự án ban đầu chọn R2, R6 và R7, bỏ R3; trên những ngày đó cách này bắt được 45,5 và 49,0% số vụ, không hơn rõ rệt so với 46,3 và 44,1% của R2 và R3.
- **Giá của việc tăng recall bằng rule** nằm trong `reference/threshold_grid_ibm.yaml`, dưới dạng bảng giá: 85% số vụ của tháng 8 và 9 cần khoảng 3.745 cảnh báo mỗi ngày.

Phiên bản 1, mô tả dưới đây, là điểm bắt đầu.

**Đã viết cho IBM (01/01/2027): R1, R2, R3 và R4,** DAG `detect_rules_ibm`, mỗi lần chạy một ngày, từ 01/08 đến 05/11/2022. Một rule dùng chung mã cho cả hai nguồn, còn ngưỡng và phiên bản thì mỗi nguồn có riêng. Ngưỡng của IBM được chọn theo số tiền và số cảnh báo của HI-Small, **không bao giờ nhìn vào nhãn**, với cùng mục tiêu khoảng một cảnh báo mỗi ngày cho 10.000 tài khoản:

| Rule | IBM, phiên bản 1 (đô la Mỹ) | Cảnh báo mỗi ngày trên HI-Small, từ ngày thứ ba | Vì sao không dùng giá trị ở bảng trên hay của AMLGentex |
| --- | --- | --- | --- |
| R1 | 3 lần nhận tiền mặt, mỗi lần từ 8.000 đến dưới 10.000, trong 2 ngày | 0 (tổng cộng 3, đều ở hai ngày đầu) | 5 lần trong một ngày thì không có gì. Trong 5 ngày có 811 tài khoản đủ 5 lần, luôn từ một người trả, mỗi ngày làm việc một lần: đó là thói quen của bộ sinh dữ liệu |
| R2 | 500.000 tiền vào, 90 đến 110% ra, trong 2 ngày | 22 | Không có mức trên thì phần lớn là tài khoản gửi đi nhiều hơn hẳn số đã nhận |
| R3 | trả cho 3 tài khoản mới trong một ngày, hoặc được 75 tài khoản mới trả | 16 | 3 ở cả hai chiều là 837 cảnh báo mỗi ngày: nhiều tài khoản lúc nào cũng được rất nhiều người trả |
| R4 | 5 triệu đến và đi từ sàn tiền số trong một ngày | 13 | Không đặt số tiền thì là 839 mỗi ngày |

- **Cửa sổ tính theo ngày trọn, không theo giờ.** Thời gian đến từng phút của IBM dùng để biết cái gì đến trước: tiền ra buổi sáng không phải là chuyển tiếp của tiền vào buổi chiều.
- **R1 nhiều khả năng gần như im lặng.** IBM có tiền mặt nhưng hầu như không có tiền mặt bị chia nhỏ. Tiền mặt ở đó đến từ một tài khoản khác, không phải nộp tại quầy.
- **R3 không sinh cảnh báo trong 2 ngày đầu của mỗi biến thể,** khi đối tác nào cũng là mới.
- **R4 không có nhánh FATF.** Không ngân hàng nào của IBM ở nước nằm trong danh sách FATF vào những tháng đó. Tài khoản mở ngay tại sàn tiền số thì được bỏ qua.
- **Bỏ các ngày sau 05/11/2022.** Ở đó chỉ còn ít giao dịch kết thúc những gì đã bắt đầu, nên chúng không nói được nhiều về một rule.

R4 quay lại phạm vi sau khi đo file thật, nhưng **không còn là rule địa lý thuần**. Lý do: `silver.bank` của IBM gán được quốc gia cho 97,7% số tài khoản (59,9% từ tên mang tên nước, 37,8% suy luận từ cách đặt tên kiểu Mỹ, ghi rõ ở cột `bank_country_source`) — độ phủ thừa sức dùng. Nhưng 31 quốc gia xuất hiện trong dữ liệu gần như toàn nền kinh tế lớn, **không có nước nào thuộc danh sách đen FATF**, nên nhánh địa lý sẽ gần như không bắn alert nào.

Thứ thật sự có trong dữ liệu là nhóm `Crytpo Bank` — 220.335 tài khoản, 2,3% — được tách thành `bank_category = CRYPTO_EXCHANGE`. Phơi nhiễm sàn tiền số là typology AML có thật và đo được ở đây, nên R4 gộp cả hai nhánh: danh sách FATF (giữ cho đúng nghiệp vụ, dù hiếm khi khớp) và đối tác tiền số (nhánh thực sự chạy). R4 là rule **chỉ IBM**, đối xứng với R5 chỉ AMLGentex.

Ngoài ra `bank_country` mở ra một đặc trưng dùng được ngay cho M1–M4 mà không cần rule nào: **giao dịch xuyên biên giới**, khi quốc gia hai đầu khác nhau. Đặc trưng này phủ 97,7% và không phụ thuộc vào danh sách FATF.

Tiền quay về X ngày 08/03 không khớp rule nào, vì nhìn riêng nó là một khoản nhận tiền bình thường. Phải nhìn cả chuỗi mới thấy, đó là việc của UC4.

### UC4. Phát hiện pattern trên đồ thị chuyển tiền

- **Mục đích:** bắt các mạng lưới mà rule từng tài khoản không thấy: scatter-gather, cycle, chuỗi trung chuyển nhiều tầng.
- **Đầu vào:** giao dịch dưới dạng cạnh có hướng, lấy từ `silver.account_edge_daily` (từ tài khoản, đến tài khoản, số tiền, thời gian). Cả hai nguồn đều có đáp án ở cấp vụ: AMLGentex qua `alert_models` (kèm vai trò và giai đoạn), IBM qua `HI-Large_Patterns.txt`. Nhờ vậy UC4 đo được recall trên cả hai nguồn — đây là use case duy nhất chạy đầy đủ ở cả hai.
- **Cách làm:** dựng đồ thị cho cửa sổ vài ngày gần nhất. Fan-in và fan-out dùng bậc vào và ra của đỉnh. Scatter-gather tìm đường hai bước A → nhiều trung gian → B. Cycle tìm chu trình có độ dài tối đa 4–5 cạnh, thời gian tăng dần theo chiều tiền đi, số tiền giảm dần vì mất phí. Trên Spark có thể dùng GraphFrames (motif finding) hoặc tự join bảng cạnh. Giới hạn độ dài và cửa sổ thời gian là bắt buộc, nếu không số đường đi bùng nổ.
- **Đầu ra:** alert cấp mạng lưới, kèm danh sách tài khoản và cạnh thuộc pattern.
- **Ví dụ:** trong cửa sổ 7 ngày, tìm thấy chu trình X → M1 → Y → công ty nước ngoài → X, dài 4 cạnh, thời gian tăng dần từ 03/03 đến 08/03, tổng số tiền giảm dần qua mỗi bước (900, 870, 850 rồi 800 triệu). Cùng lúc, X → M1, M2, M3 → Y là một scatter-gather. Hai alert này cùng mạng với alert R1–R4, nên UC5 sẽ gộp chung.

**Phần đang có (31/12/2026): vòng tròn và scatter-gather trên AMLGentex**, là task thứ hai của DAG `detect_rules_amlgentex`, mỗi lần chạy một tháng. Mỗi mẫu tìm được là một dòng của `gold.graph_pattern_hit` kèm đủ các tài khoản, và một cảnh báo cùng mã trong `gold.alert_raw`, đặt trên tài khoản nơi tiền xuất phát. Ngưỡng nằm trong `reference/graph_patterns.yaml`. Những điểm khác phần trên và lý do:

- **Cách chọn ngưỡng.** Không bao giờ nhìn vào nhãn. Các cạnh được so với chính chúng sau khi xáo trộn ngày: ai chuyển cho ai và bao nhiêu vẫn giữ nguyên, chỉ thứ tự thời gian bị phá, nên những gì còn tìm thấy là do ngẫu nhiên.

| Mẫu | Cửa sổ | Số lần trong năm | Sau khi xáo trộn ngày |
| --- | --- | --- | --- |
| Vòng tròn từ 3 đến 5 tài khoản | 14 ngày | 99 | 3 đến 8 |
| Như trên, và số tiền giảm qua từng bước | 14 ngày | 22 | 0 đến 1 |
| Scatter-gather có từ 2 trung gian | 14 ngày | 66 | 0 đến 6 |
| Như trên, từ 3 trung gian | 14 ngày | 4 | 0 |
| Chuỗi 3 lần chuyển, mỗi lần chuyển tiếp 80 đến 100% | 14 ngày | 407 | 323 |

- **14 ngày chứ không phải 7.** Bảy ngày chỉ tìm được 29 vòng tròn và 9 scatter-gather. Với 28 ngày, cứ khoảng bảy kết quả thì một là do ngẫu nhiên.
- **Số tiền là bằng chứng, không phải điều kiện.** Đòi số tiền phải giảm dần thì mất ba phần tư số vòng tròn. Mỗi kết quả ghi rõ đã gửi đi bao nhiêu và về đến nơi bao nhiêu.
- **Không làm chuỗi trung chuyển.** Ngẫu nhiên cũng tạo ra gần bằng ấy chuỗi, nên cảnh báo về chuỗi không nói lên điều gì. Rule R2 đã nhìn thấy từng tài khoản chuyển tiếp tiền.
- **Fan-in và fan-out** là rule R3.
- **IBM làm sau:** ở đó có tài khoản có hàng nghìn đối tác, cần đặt giới hạn trước khi nối các cạnh với nhau.
- Hai task chạy lần lượt, vì cùng ghi vào `alert_raw`.

## Nhóm 2: Cảnh báo, điều tra và tinh chỉnh (UC5–UC6)

Nhóm này là serving layer chính của AML. UC5 biến hàng trăm alert thô thành một hàng đợi case cho điều tra viên. UC6 dùng kết quả điều tra để đo và chỉnh rule.

![cảnh báo, điều tra và tinh chỉnh · UC5–UC6, 1 vòng phản hồi](../images/usecase-03-canh-bao-dieu-tra.png)

*Hình: cảnh báo, điều tra và tinh chỉnh · UC5–UC6, 1 vòng phản hồi*

Trong project của bạn không có điều tra viên thật. Nhãn có sẵn trong dataset đóng vai kết luận điều tra, nên vòng phản hồi vẫn chạy trọn vẹn.

### UC5. Quản lý cảnh báo và hồ sơ

- **Mục đích:** điều tra viên chỉ xử lý được một số case mỗi ngày, nên phải gộp alert trùng và đưa case nguy hiểm nhất lên đầu.
- **Đầu vào:** alert thô từ UC2, UC3, UC4; hạng rủi ro từ UC1; giao dịch liên quan.
- **Cách làm:**
  1. Loại trùng: cùng rule, cùng tài khoản, cùng cửa sổ thì chỉ giữ một alert.
  2. Gộp thành case: các tài khoản có alert và có giao dịch với nhau trong cửa sổ 7 ngày thì vào cùng một case (tìm thành phần liên thông trên đồ thị các tài khoản có alert).
  3. Chấm điểm case: cộng trọng số các rule khác nhau bị kích hoạt, hạng rủi ro khách, tổng số tiền, số typology khác nhau. Nhiều rule khác loại cùng bắt một mạng thường đáng tin hơn một rule bắt nhiều lần.
  4. Đẩy vào hàng đợi: mỗi case có trạng thái (Mới, Đang điều tra, Đóng, Đã lập STR), người phụ trách, hạn xử lý, và bằng chứng (danh sách giao dịch, đồ thị nhỏ của mạng, thông tin KYC).
  5. Ghi nhận quyết định: kết luận và lý do được ghi lại, rồi nạp ngược vào lakehouse cho UC6.
- **Mô phỏng điều tra viên:** case được coi là đáng ngờ nếu có ít nhất một giao dịch mang nhãn rửa tiền trong dataset. Để việc xếp ưu tiên có ý nghĩa, giả định mỗi ngày chỉ xử lý được N case đầu hàng đợi (ví dụ 50), còn lại tồn sang hôm sau.
- **Phục vụ:** hàng đợi cần đọc và ghi trạng thái, nên đồng bộ từ gold sang một cơ sở dữ liệu vận hành (Postgres), kèm giao diện đơn giản để mở case và chọn kết luận.
- **Ví dụ:** mạng của X sinh 9 alert thô: R1 trên X, R3 trên X và Y, R2 trên M1, M2, M3, khớp tên ở UC2, cycle và scatter-gather ở UC4. Tất cả gộp thành 1 case gồm 5 tài khoản và 4 typology khác nhau, điểm 95 trên 100, đứng đầu hàng đợi ngày 08/03. Điều tra viên kết luận đáng ngờ và lập STR. Trong khi đó alert R3 của B (chuyển cho 3 người thân dịp Tết) được 15 điểm và đóng với lý do "hành vi gia đình".

### UC6. Đo hiệu quả và tinh chỉnh ngưỡng

- **Mục đích:** biết rule nào đáng giữ, rule nào chỉ sinh nhiễu, typology nào đang bị bỏ sót, và ngưỡng nào hợp với số điều tra viên.
- **Đầu vào:** alert và case (UC5), nhãn ở cấp giao dịch trong `aml_labels`, nhãn typology (`modelType` của AMLGentex, file pattern của IBM), bảng cấu hình rule. Riêng AMLGentex còn có nhãn hành vi hợp pháp (`normal_pattern`), cho phép trả lời thêm một câu hỏi mà IBM không trả lời được: alert sai đang rơi vào loại hành vi bình thường nào.
- **Cách làm:**
  1. Theo từng rule: tính số alert, precision, số TP mà chỉ rule đó bắt được (đóng góp riêng). Rule có precision thấp và đóng góp riêng gần 0 là ứng viên bỏ.
  2. Theo từng typology: recall của cả hệ thống. Typology có recall thấp chỉ ra chỗ cần thêm rule.
  3. Thử ngưỡng (backtest): chạy lại UC3 trên các ngày đã qua với nhiều bộ ngưỡng, ghi kết quả vào bảng thí nghiệm. Việc này chỉ làm được nếu pipeline chạy lại một ngày cũ cho ra cùng kết quả.
  4. Xếp hạng alert bằng ML: huấn luyện gradient boosting trên đặc trưng của UC3 và UC4 để chấm điểm alert, chia train/val/test theo thời gian. Bốn mô hình: M1 train trên toàn bộ feature của AMLGentex (champion), M2 trên toàn bộ feature của IBM (benchmark), M3 và M4 chỉ dùng bộ feature chung để đo chéo miền. Kết quả bốn mô hình ghi vào `aml_analysis.evaluation.cross_domain_eval` dưới dạng ma trận 2×2 train × test.
- **Đầu ra:** bảng hiệu quả rule theo kỳ, ma trận typology × rule, bảng kết quả thử ngưỡng. Ngưỡng được chọn ghi thành phiên bản mới trong bảng cấu hình rule.
- **Ví dụ:** kết quả một tháng (số giả định):

| Rule | Số alert | TP | Precision | TP chỉ rule này bắt | Nhận xét |
| --- | --- | --- | --- | --- | --- |
| R1 Chia nhỏ tiền mặt | 1.200 | 180 | 15% | 90 | Giữ |
| R2 Tiền vào ra nhanh | 3.000 | 270 | 9% | 150 | Giữ, thử nâng ngưỡng tiền vào |
| R3 Nhiều đối tác | 6.000 | 120 | 2% | 5 | Phần lớn đã được UC4 bắt, ứng viên bỏ |
| UC4 Cycle | 400 | 160 | 40% | 140 | Giữ, là cách duy nhất bắt được cycle |

R3 sinh nhiều alert nhất mà gần như không bắt thêm được gì riêng, nên bỏ R3 giảm 6.000 alert mỗi tháng mà chỉ mất 5 TP. Ngân hàng thật khó có bảng này vì họ không biết giao dịch rửa tiền nào bị bỏ sót. Dataset tổng hợp cho bạn biết điều đó.

**Đang chạy (01/01/2027): phần đo.** DAG `measure`, chạy bằng tay, dưới danh tính `svc-eval`: bước 1 và 2 ở trên, cộng với alert sai theo hành vi bình thường, cho từng tháng và cho cả khoảng ngày, và các tên được cấy của UC2. Số liệu là số tổng hợp trong `gold.rule_performance`, `gold.typology_coverage`, `gold.fp_by_normal_pattern` và `gold.screening_performance`; không có tài khoản hay giao dịch nào trong đó. Việc đo không đổi ngưỡng nào.

- **IBM có DAG riêng,** `measure_rules_ibm`, cho R1 đến R4. Mỗi bộ dữ liệu (HI-Large, LI-Large, HI-Small) được đo riêng, tên bộ nằm trong khoá của hai bảng, vì mỗi bộ có tỷ lệ rửa tiền khác nhau và một con số gộp cả ba thì không mô tả đúng bộ nào. Không có bảng alert sai theo hành vi bình thường, vì IBM không có nhãn này. Job từ chối khoảng ngày có một ngày mà các rule chưa chạy. Không so precision này với AMLGentex: nhãn của IBM có tính bắc cầu.
- **Ba cấp, không phải hai.** Thêm cấp ALERT bên cạnh TXN và ACCOUNT: trong 100 alert, bao nhiêu cái đáng mở. Một alert đúng khi có ít nhất một giao dịch của nó là rửa tiền. Cấp này không có recall, vì không ai nói được đáng lẽ phải có bao nhiêu alert.
- **`base_rate` đứng cạnh precision của giao dịch và tài khoản:** người chọn bừa sẽ đúng bao nhiêu. Nó tính trên mọi giao dịch, kể cả lương và chi tiêu, là những thứ các rule không xét. Rule đúng 15% là tốt khi base rate là 0,1%, và vô dụng khi base rate cũng là 15%.
- **Một vụ được bắt** khi một rule đang dùng chỉ vào ít nhất một giao dịch của vụ đó, bất kể lúc nào. `detected_by` cho biết mỗi rule bắt được bao nhiêu vụ: đó là ma trận typology × rule.
- **Một alert của UC4 chỉ tính cho một tài khoản,** nơi dòng tiền bắt đầu, nên ở cấp ACCOUNT một vòng bốn tài khoản chỉ tìm được nhiều nhất một. Cấp TXN và số vụ cho thấy phần còn lại. Một tài khoản được tính là đúng khi nó rửa tiền trong cùng kỳ: alert ở những ngày đầu tháng có thể trông như sai vì việc rửa tiền nằm ở tháng trước, nên hãy đọc cấp này trên cả năm.
- **UC2:** một tên được cấy coi là tìm thấy khi hit rơi đúng vào thực thể đã cấy. Precision trên AMLGentex nói lên rất ít: các tên còn lại được sinh sao cho không giống danh sách.
- **Chưa có:** mô hình xếp hạng (bước 4).

**Thử ngưỡng (bước 3)** là DAG `try_thresholds`, chạy bằng tay, dưới danh tính `svc-eval`. File `reference/threshold_grid.yaml` ghi thử những bộ tham số nào, trên những ngày nào, và chọn ra sao; file này được merge trước khi ai xem kết quả. Mỗi bộ được chạy bằng chính mã phát hiện, và số tổng hợp nằm trong `gold.threshold_experiment`.

**IBM có phần thử riêng,** DAG `try_thresholds_ibm` với file `reference/threshold_grid_ibm.yaml`. Chủ dự án ưu tiên recall hơn precision (01/01/2027), nên các bộ tham số được chọn cùng nhau: bắt được nhiều vụ rửa tiền nhất trong giới hạn 1.200 alert mỗi ngày cho HI-Large và LI-Large, lấy trung bình hai bộ dữ liệu. Được lên tới 1.500 nếu mỗi vụ bắt thêm tốn không quá 50 alert. Mỗi rule một bộ tham số, hoặc không dùng rule đó. Thử trên 01/08 đến 30/09, vì một vụ kéo dài trung vị 28 ngày, lâu nhất 70 ngày, rồi xác nhận một lần trên 01/10 đến 05/11. Mọi tài khoản có rửa tiền đều được thử, còn các tài khoản khác lấy một phần mười và alert của chúng được tính gấp mười: số alert đúng là chính xác, tổng số alert là ước lượng. R2 và R3 có thể chỉ xét chuyển khoản ACH, loại mang phần lớn giao dịch rửa tiền của IBM; đó là do cách tạo dữ liệu, thanh toán thật sẽ cho kết quả thấp hơn. R2 còn có thể chỉ tính giao dịch với đối tác mới gặp trong những ngày đó, vì tiền nhà và tiền lương luôn đi qua cùng những tài khoản. R4 không được thử, vì `svc-eval` không đọc bảng ngân hàng.

- **Hai phần của năm.** Mọi bộ được thử trên 01/01 đến 05/11. Tám tuần cuối chỉ được đo một lần, cho phiên bản đang dùng và bộ được đề xuất của mỗi rule; job từ chối đo lần thứ hai. Đừng merge ngưỡng mới giữa hai lần chạy: khi đó job dừng lại, vì bộ được đề xuất không còn gì để so sánh.
- **Cách chọn:** bắt được ít nhất bằng số vụ của phiên bản đang dùng, rồi lấy tỷ lệ alert đúng cao nhất. Job chỉ đề xuất; con người duyệt bằng một pull request trên `reference/`.
- **`min_returned_share` là tham số mới của CYCLE,** chưa phiên bản nào dùng: số tiền quay về ít nhất bằng tỷ lệ đó so với số đã gửi, và không nhiều hơn.
- **Ba giới hạn.** Số tổng của cả năm đã được đọc trước khi viết phép thử này, nên tám tuần cuối là bằng chứng yếu hơn so với tài liệu 07. Mỗi kiểu chỉ có 10 vụ một năm, nên hơn kém một vụ là do ngẫu nhiên. Và alert ở những tuần đầu của phần holdout có thể dựa vào giao dịch trước đó, cửa sổ của bộ càng dài thì càng nhiều.

**Kết quả thử (01/01/2027),** thí nghiệm `d0683f16c129`, số alert đúng trên tổng số alert và số vụ rửa tiền bắt được:

| Rule | Bộ ngưỡng | 01/01 – 05/11 (60 vụ) | 06/11 – 31/12 (10 vụ) | Quyết định |
| --- | --- | --- | --- | --- |
| R2 | 1.000 tiền vào, 2 ngày (phiên bản 1) | 12 trên 166, 10 vụ | 2 trên 11, 3 vụ | `SHADOW` |
| R2 | 2.000 tiền vào, 5 ngày (phiên bản 2) | 12 trên 37, 10 vụ | 3 trên 5, 4 vụ | Đang dùng |
| CYCLE | 14 ngày | 1 trên 86, 1 vụ | 1 trên 13, 1 vụ | Giữ |
| CYCLE | 21 ngày | 5 trên 156, 5 vụ | 1 trên 27, 1 vụ | Không giữ được lợi thế |
| R3 | 3 đối tác mới trong 1 ngày | 42 trên 141, 8 vụ | 26 trên 27, 4 vụ | Giữ, tốt nhất trong các bộ của nó |
| SCATTER_GATHER | 2 trung gian, 14 ngày | 33 trên 52, 16 vụ | 11 trên 14, 4 vụ | Giữ, tốt nhất trong các bộ của nó |

- **R2 mới có cái giá của nó.** Nó bắt được ít nhất bằng số vụ cũ, nhưng nhiều vụ hơn trong đó đã được rule khác bắt. Tính chung mọi rule thì mất 3 vụ ở phần đầu và 1 vụ ở tám tuần cuối, đổi lại bớt 135 alert phải mở. Cách chọn xét từng rule riêng lẻ nên không thấy điều này. Phiên bản 1 được giữ ở `SHADOW`: cột `unique_tp` của nó trong `gold.rule_performance` là phần rửa tiền mà chỉ nó còn tìm thấy, đếm theo giao dịch và tài khoản, không theo vụ.
- **Tám tuần cuối đã dùng hết.** Lần thử ngưỡng sau cần những ngày chưa ai xem, từ một lần sinh dữ liệu mới.

## Danh mục dataset miễn phí

Ba nguồn đủ cho cả 6 use case: một bộ sinh dữ liệu làm luồng chính (AMLGentex), một bộ có nhãn quy mô lớn làm benchmark (IBM HI-Large), và một danh sách công khai cho UC2 (OpenSanctions).

| Dataset | URL | Quy mô | Nội dung chính | Dùng cho | Giấy phép |
| --- | --- | --- | --- | --- | --- |
| AMLGentex (luồng chính) | [GitHub](https://github.com/aidotse/AMLGentex) | Bộ sinh dữ liệu, quy mô tùy cấu hình. Tôi đã chạy thử 10.000 tài khoản × 365 ngày; muốn lớn hơn thì chia shard và chạy song song | Nhãn từng dòng, nhãn pattern rửa tiền VÀ nhãn pattern hợp pháp, số dư hai đầu, KYC (tuổi, lương), nhiều ngân hàng. Không có quốc gia | UC1–UC6 | Xem repo |
| IBM Transactions for AML (AMLworld) | [Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml), [GitHub](https://github.com/IBM/AML-Data) | 6 bộ. HI-Small khoảng 5 triệu giao dịch, 515 nghìn tài khoản. Medium khoảng 31–32 triệu. Large 176–180 triệu | Giao dịch có nhãn từng dòng, kèm file pattern mô tả từng vụ rửa tiền | UC3, UC4, UC6 (benchmark) | Dữ liệu theo CDLA-Sharing-1.0 |
| OpenSanctions | [Bulk data](https://www.opensanctions.org/docs/bulk/), [điều kiện dùng miễn phí](https://www.opensanctions.org/docs/commercial/exemption/) | Khoảng 2 triệu thực thể từ gần 300 nguồn | Danh sách cấm vận, PEP, thực thể rủi ro; có bản CSV và JSON, cập nhật vài giờ một lần | UC2 | CC BY-NC 4.0, miễn phí cho mục đích phi thương mại |

### Chi tiết hai bộ giao dịch

**IBM Transactions for AML.** Chia hai nhóm: HI có tỷ lệ rửa tiền cao hơn, LI thấp hơn. Mỗi nhóm có Small, Medium, Large. Khoảng thời gian ngắn: Small 10 ngày, Medium 16 ngày, Large 97 ngày (năm 2022). Các cột giao dịch: Timestamp, From Bank, Account, To Bank, Account, Amount Received, Receiving Currency, Amount Paid, Payment Currency, Payment Format, Is Laundering. Nhãn có tính bắc cầu: tiền bẩn chuyển tiếp sang tài khoản khác thì giao dịch sau cũng mang nhãn rửa tiền. Bộ này mô phỏng nhiều ngân hàng và nhiều loại tiền. Mỗi biến thể còn có file `<rate>-<size>_accounts.csv` riêng (Bank Name, Bank ID, Account Number, Entity ID, Entity Name); HI-Large có 2.126.855 tài khoản, 670.231 thực thể và 122.333 ngân hàng mang 80.180 tên. Số liệu đo trên file thật:

| Biến thể | Giao dịch | Nhãn dương | Tỷ lệ | Số ngày |
| --- | ---: | ---: | ---: | ---: |
| HI-Large | 179.702.229 | 225.546 | 0,1255% | 97 |
| LI-Large | 176.066.557 | 100.604 | 0,0571% | 97 |
| HI-Medium | 31.898.238 | 35.230 | 0,1104% | 16 |
| LI-Medium | 31.251.483 | 16.041 | 0,0513% | 16 |
| HI-Small | 5.078.345 | 5.177 | 0,1019% | 10 |
| LI-Small | 6.924.049 | 3.565 | 0,0515% | 10 |

Mất cân bằng 1:800 bên HI và 1:1750 bên LI. Con số này quyết định M1–M4 phải đo bằng PR-AUC chứ không phải ROC-AUC, và đặt trần thực tế cho alert rate. HI-Large chạy khoảng 1,85 triệu giao dịch mỗi ngày, nên partition theo `business_date` cho ra 97 partition cỡ 35–55 MB sau khi nén — vừa tầm, không cần chia nhỏ thêm.

Phân bố `Payment Format` trên toàn bộ 431 triệu giao dịch: Cheque 39,1%, Credit Card 28,1%, ACH 12,2%, Cash 10,2%, Reinvestment 4,6%, Wire 3,6%, Bitcoin khoảng 2,2%. **Reinvestment luôn là giao dịch tự quay vòng**, hai đầu cùng một tài khoản — đo ở cả sáu biến thể, không có ngoại lệ. Nhưng chiều ngược lại không đúng: khoảng 2% giao dịch ACH, Bitcoin, Cheque, Credit Card, Cash và Wire cũng tự quay vòng. Nên bộ lọc cho `account_edge_daily` phải là `from_account_key != to_account_key`, không phải lọc theo payment format.

### Quyết định đã chốt

- **AMLGentex làm luồng chính.** Là bộ duy nhất có KYC và số dư (nên làm được UC1 và biến thể balance của R2), có nhãn hành vi hợp pháp (nên UC6 phân tích được alert sai), và sinh được chuỗi ngày dài tùy ý (nên cửa sổ 30 ngày và backtest có đủ lịch sử).
- **IBM HI-Large làm benchmark.** Đây là bộ có nhãn được dùng rộng rãi nhất, nên con số đo trên nó so sánh được với người khác, và quy mô 176–180 triệu giao dịch đủ nặng để thử hiệu năng Spark thật sự. Nhưng nhãn có tính bắc cầu, và KYC thì mỏng — chỉ có loại hình pháp lý của thực thể, không có tuổi, thu nhập hay số dư — nên không dùng làm luồng chính.
- **Chỉ nạp HI-Large, LI-Large và HI-Small; bỏ hẳn Medium.** Đo trên file thật cho thấy toàn bộ tài khoản của Medium nằm trong Large (trùng 100%), nhưng `Entity ID` thì bị đánh số lại hoàn toàn — HI-Medium và HI-Large không chung một mã thực thể nào. Nạp cả hai là có hai phiên bản mâu thuẫn của cùng tập tài khoản mà không gì báo lỗi. Cần bộ cỡ trung để thử Spark thì cắt 16 ngày đầu của Large, vừa đúng kích thước Medium vừa không xung đột định danh.
- **Nạp cả HI lẫn LI.** Hai biến thể cho hai điểm vận hành: HI-Large 0,1255% nhãn dương, LI-Large 0,0571%. Có cả hai thì đo được mô hình xuống cấp thế nào khi tỷ lệ bẩn giảm một nửa — đúng thứ UC6 và ma trận chéo cần. Giá phải trả là thêm 15,6 GB và gấp đôi thời gian chạy.
- **`variant` nằm trong khóa chính của mọi bảng IBM.** Cùng một cặp `(bank_id, account_number)` xuất hiện ở hai biến thể là hai tài khoản khác nhau — HI-Large và LI-Large chỉ chung 0,7% tài khoản, HI-Small và HI-Large chỉ chung 19 tài khoản. Cột `source_partition` ở `silver.account` và `silver.transaction` giữ vai trò này, tương đương `shard_id` bên AMLGentex. Không bao giờ join ngang giữa hai biến thể.
- **Hai bộ không chung tài khoản nên không join với nhau.** Mỗi nguồn đứng riêng một catalog, cùng một schema bảng lõi, cộng bảng `_ext` riêng cho những cột chỉ một bên có. Chi tiết ở tài liệu data model.
- **Chỉ IBM có địa lý, và chỉ ở mức suy ra từ tên ngân hàng.** AMLGentex không có quốc gia: cột `city` là thành phố tổng hợp dạng `city_0`, không thay thế được. Phía IBM gán được quốc gia cho 97,7% số tài khoản, nên yếu tố địa lý trong UC1 vẫn nằm ngoài phạm vi (UC1 chạy trên AMLGentex), còn R4 thì quay lại dưới dạng rule chỉ-IBM về đối tác rủi ro cao.

## Từ dataset dựng được những bảng nào

Phần này chỉ nêu nguyên tắc. Danh sách bảng đầy đủ — 52 định nghĩa bảng, grain của từng bảng, 455 dòng từ điển cột kèm ánh xạ từ cột gốc của mỗi nguồn — nằm trong tài liệu data model và file Excel đi kèm; để ở một chỗ duy nhất thì hai tài liệu không lệch nhau. Nguyên tắc quan trọng nhất: **tách nhãn ra catalog riêng** (`aml_labels`), để job phát hiện không bao giờ đọc được đáp án. Chỉ UC5 (mô phỏng điều tra viên) và UC6 (đo hiệu quả) được đọc.

### Bronze: nạp nguyên trạng

| Bảng bronze | Nguồn | Cách nạp |
| --- | --- | --- |
| amlgentex\_tx\_log | temporal/tx\_log.parquet | Replay theo cột step: mỗi ngày nghiệp vụ nạp những dòng có base\_date + step bằng ngày đó |
| amlgentex\_accounts | spatial/accounts.csv | Nạp lại toàn bộ mỗi shard |
| amlgentex\_alert\_models, amlgentex\_normal\_models | spatial/alert\_models.csv, spatial/normal\_models.csv | Nạp một lần, là đáp án. normal\_models là nhãn hành vi hợp pháp, IBM không có |
| ibm\_trans\_raw | File HI-Large\_Trans.csv | Cắt theo ngày của Timestamp, thả từng ngày vào vùng landing để mô phỏng dữ liệu đến hằng ngày |
| ibm\_patterns\_raw | File pattern IBM | Nạp một lần, là đáp án |
| opensanctions\_raw | Bản CSV hoặc JSON của OpenSanctions | Tải lại định kỳ, mỗi lần là một snapshot có ngày |
| customer\_name\_seed | Tên tự sinh bằng Faker, cấy khoảng 500 tên từ snapshot OpenSanctions S0 | Sinh một lần, giữ cố định để kết quả tái lập được |

### Silver: schema chung cho hai bộ giao dịch

Ba bảng lõi (`transaction`, `account`, `account_edge_daily`) có schema giống hệt nhau ở cả hai nguồn, sinh từ cùng một định nghĩa trong code. Những cột chỉ một nguồn có — số dư, KYC, số tiền bên nhận — nằm ở bảng `_ext` riêng, nối 1–1 với bảng lõi bằng `txn_id` hoặc `account_key`. Nhờ vậy job dùng chung chỉ phụ thuộc vào bảng lõi, còn rule cần số dư phải join tường minh vào một bảng không tồn tại ở IBM, nên nó báo lỗi to thay vì âm thầm trả về không alert nào.

Hai lưu ý khi dựng:

- **Tiền tệ:** IBM có nhiều loại tiền trong cùng bộ. Ngưỡng rule phải áp trên cùng một đơn vị, nên cần thêm cột amount\_base quy đổi về một loại tiền bằng bảng tỷ giá cố định do bạn tự khai báo.
- **Chiều dài lịch sử khác nhau:** IBM HI-Large trải 97 ngày, còn AMLGentex sinh được bao nhiêu ngày tùy cấu hình. Cửa sổ 30 ngày và việc backtest ngưỡng vì thế chỉ có đủ lịch sử trên AMLGentex. Cột `window_complete_30d` đánh dấu những dòng chưa đủ 30 ngày lịch sử để loại chúng khỏi tập train.

## Ánh xạ sang data pipeline

Mỗi use case sinh một hoặc vài bảng gold từ các bảng silver ở trên, và các bảng này được phục vụ theo ba kiểu: hàng đợi vận hành, dashboard, và bảng lịch sử bất biến. Tên bảng chỉ là gợi ý.

### Bảng gold và cách phục vụ theo use case

| Use case | Đọc từ silver | Bảng gold | Kiểu phục vụ | Nhịp |
| --- | --- | --- | --- | --- |
| UC1 Rủi ro khách hàng | account\_profile, account\_edge\_daily | customer\_risk\_daily | Tra cứu theo tài khoản, BI phân bố hạng rủi ro | Mỗi lần một tháng khi nạp lịch sử |
| UC2 Sàng lọc | account\_ext, watchlist\_entity | screening\_hit | Hàng đợi xác nhận khớp tên | Bấm tay, mỗi khi danh sách đổi (tài khoản thì không đổi) |
| UC3 Rule | transaction, account\_counterparty và customer\_risk\_daily cho R5 | alert\_raw | Bảng lịch sử; chạy lại một kỳ thì thay cảnh báo của kỳ đó | Mỗi lần một tháng khi nạp lịch sử |
| UC4 Đồ thị | account\_edge\_daily, transaction | graph\_pattern\_hit, alert\_raw | Bảng lịch sử; chạy lại một kỳ thì thay kết quả của kỳ đó | Mỗi lần một tháng cho phần lịch sử, cửa sổ 14 ngày |
| UC5 Cảnh báo và hồ sơ | alert\_raw, customer\_risk\_daily, transaction | aml\_case, case\_alert, case\_decision | Postgres + giao diện điều tra, có ghi ngược | Ngày |
| UC6 Đo và tinh chỉnh | alert\_raw, case\_decision, txn\_label, laundering\_pattern | rule\_performance, typology\_coverage, threshold\_experiment | Dashboard | Tuần hoặc tháng, và khi thử ngưỡng |

UC1 không tự đọc `silver.account_ext`: bảng đó chứa tên khách hàng và bị đóng với `svc-detect` (tài liệu 06, mục 4.2). Vì vậy job của các bộ dữ liệu tĩnh (`svc-pipeline`) chép các cột UC1 cần (tuổi, lương, số dư ban đầu) sang `features.account_profile`.

### Thứ tự chạy mỗi ngày nghiệp vụ

1. Nạp file giao dịch của ngày vào bronze, chuẩn hoá vào silver transaction, cập nhật account và account\_edge\_daily.
2. UC1 tính lại hạng rủi ro, UC2 sàng lọc tài khoản mới (và toàn bộ nếu danh sách đổi).
3. UC3 rồi đến UC4, cùng ghi vào alert\_raw.
4. UC5 gộp alert thành case, đẩy sang Postgres, mô phỏng điều tra viên xử lý N case đầu hàng đợi, nạp quyết định ngược vào lakehouse.
5. UC6 chạy theo tuần hoặc tháng, hoặc khi bạn muốn thử ngưỡng mới.

Với Airflow và `catchup=True`, tắt máy vài ngày rồi bật lại thì các ngày bị lỡ tự chạy bù theo thứ tự.

### Ba yêu cầu kỹ thuật lặp lại

- **Không rò rỉ nhãn:** txn\_label và laundering\_pattern chỉ được UC5 và UC6 đọc. Nếu UC3 hoặc UC4 vô tình join với nhãn, kết quả đo ở UC6 trở nên vô nghĩa. Có thể ép bằng quyền trong Unity Catalog: job phát hiện chạy bằng tài khoản không có quyền USE CATALOG trên aml\_labels.
- **Cửa sổ trượt và chạy lại được:** account\_window\_agg của ngày D phụ thuộc giao dịch của D−6 đến D. Chạy lại ngày D phải ra cùng kết quả (ghi đè theo partition, không append), vì UC6 cần backtest nhiều bộ ngưỡng trên cùng dữ liệu.
- **Giải trình được:** mỗi alert lưu rule, phiên bản tham số, giá trị đo được, danh sách giao dịch gây ra nó. Mỗi case lưu toàn bộ lịch sử trạng thái. Đây là yêu cầu kiểm toán của mọi hệ thống AML thật.

## Nguồn

- [IBM AML-Data trên GitHub](https://github.com/IBM/AML-Data)
- [IBM Transactions for AML trên Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml)
- [Bài báo AMLworld (NeurIPS 2023)](https://arxiv.org/pdf/2306.16424)
- [OpenSanctions: dữ liệu hàng loạt](https://www.opensanctions.org/docs/bulk/)
- [OpenSanctions: điều kiện dùng miễn phí](https://www.opensanctions.org/docs/commercial/exemption/)
- [FATF: danh sách xám tháng 10/2026](https://www.fatf-gafi.org/en/publications/High-risk-and-other-monitored-jurisdictions/increased-monitoring-october-2026.html)
- [FATF: danh sách đen tháng 06/2026](https://www.fatf-gafi.org/content/fatf-gafi/en/publications/High-risk-and-other-monitored-jurisdictions/call-for-action-june-2026.html)
- [IBM AMLSim](https://github.com/IBM/AMLSim)
- [SynthAML, Scientific Data 2023](https://www.ncbi.nlm.nih.gov/pmc/articles/PMC10539331/)
- [AMLGentex trên GitHub](https://github.com/aidotse/AMLGentex)
