# 1. Seçilen Gerçek Konum ve SUMO Yol Ağı

## 1.1 Gerçek konum ve kavşak seçimi

Simülasyon alanı olarak İstanbul ili Pendik ilçesi **Sahil Bulvarı** üzerindeki ardışık üç sinyalize kavşaktan oluşan koridor seçilmiştir (`osm.wizardcfg` sınır kutusu: `29.2724, 40.8552` – `29.2816, 40.8594`). Kavşakların mantıksal adları, konumları ve koridor üzerindeki sıraları şöyledir:

| Mantıksal Kimlik | Konum / Kesişim | Enlem, Boylam | Önceki Kavşağa Mesafe |
|---|---|---:|---:|
| **K1** | Künye Sokak – Sahil Bulvarı | `40.8578, 29.2739` | — |
| **K2** | Bekçi Sokak – Sahil Bulvarı | `40.8566, 29.2768` | `274,1 m` |
| **K3** | İstasyon Caddesi / servis erişimi – Sahil Bulvarı | `40.8563, 29.2801` | `307,6 m` |

**Bu üç kavşağın seçilme nedenleri:**
- **Karşılıklı trafik etkileşimi:** Kavşaklar aynı bölünmüş ana arter (Sahil Bulvarı) üzerinde birbirine yaklaşık `274 m` ve `308 m` mesafede konumlanmaktadır. Bir kavşakta oluşan kuyruk ve faz gecikmesi, doğrudan bir sonraki kavşağın giriş akışını ve kuyruk boyunu etkilemektedir.
- **Yan yol bağlantıları:** Her üç kavşakta da ana yola bağlanan ikincil sokak veya servis erişim kolu (`Künye Sokak`, `Bekçi Sokak`, `İstasyon Caddesi / servis erişimi`) bulunmaktadır. Bu yapı, hem koridor geneli ana yol yoğunlaşması (`S2`) hem de tek kavşağa yerel yan yol katılımı (`S3`) senaryolarının aynı ağ üzerinde test edilmesine olanak tanımaktadır.
- **Ölçeklenebilir kompakt ağ:** Yalnızca seçilen koridor ve besleyici yan sokakları kapsayan alt ağ (`111` düğüm, `255` yönlü kenar), gereksiz çevre trafiğini dışarıda bırakarak simülasyon adım süresini düşük tutmakta ve sonuçların yorumlanmasını netleştirmektedir.

## 1.2 Harita kaynağı, lisansı ve ağ üretimi

- **Veri kaynağı ve lisans:** Yol geometrisi **OpenStreetMap (OSM)** verisinden alınmıştır. OpenStreetMap verisi **Open Database License (ODbL)** lisansı altında (`© OpenStreetMap contributors`) kullanılmaktadır.
- **Kullanılan araçlar:** Eclipse SUMO `1.29.0` paketindeki **OSM Web Wizard** (`simulation/pendik_osm/osm.wizardcfg`, yalnızca `passenger` araç türü etkin) ve **netconvert `1.29.0`** (`simulation/pendik_osm/osm.project.netccfg`).
- **Ağ dönüşüm ayarları:**
  - Çıktı dosyası: `simulation/pendik_osm/osm_project.net.xml.gz` (`osm_bbox.osm.xml.gz` kaynağından).
  - Yakın sinyal düğümlerini tek kavşak altında toplamak ve trafik ışıklarını doğru üretmek için `tls.join=true` (`tls.join-dist=40`), `tls.guess-signals=true` (`tls.guess-signals.dist=50`), `junctions.join=true` ve `keep-edges.by-vclass=passenger` seçenekleri kullanılmıştır.
  - `SUMO-GUI` üzerinden üç kavşağın da `tlLogic` tanımı, yol bağlantıları, tek yönler ve şerit sayıları görsel olarak doğrulanmıştır.

## 1.3 Taşınabilirlik ve ayar dosyası ayrımı

Sistemin başka bir trafik ağına kod değişikliği olmadan taşınabilmesi için (PDF Madde 4), SUMO içindeki kavşak/sinyal kimlikleri ve ölçülen gelen şerit listeleri kod içine gömülmemiş, `config/network.yaml` dosyasında tanımlanmıştır:

- `K1`: `tls_id = cluster_13158426526_13158426543_1842915369_2229990893` (6 gelen şerit: Künye Sokak ve Sahil Bulvarı iki yön).
- `K2`: `tls_id = cluster_13158426525_13158426532_13158426556_1842915393_#1more` (5 gelen şerit: Bekçi Sokak ve Sahil Bulvarı iki yön).
- `K3`: `tls_id = joinedS_13158426553_cluster_13158426529_13158426538_1842915337_2229990796_#1more` (`sumo_junction_ids` iki birleşik düğümü içerir: `13158426553` ve `cluster_13158426529_13158426538_1842915337_2229990796_#1more`; 5 gelen şerit). İki birleşik düğüm arasındaki `0.20 m` uzunluğundaki iç bağlantı şeritleri (`227709810#3_0`, `227709810#3_1`) `excluded_internal_lanes` altında ölçüm dışı bırakılmış; İstasyon Caddesi çıkış kenarı (`860709475`) ise `outgoing_only_edges` olarak ayrıca belgelenmiştir.

Bu sayede üretici, koşucu, Spark işi ve karar servisi kodlarında yalnızca mantıksal `K1`, `K2`, `K3` kimlikleri ve `config/network.yaml` soyutlaması kullanılır. Başka bir ağa geçildiğinde servis kodları değişmez; ancak yeni ağ için `config/network.yaml` eşlemesinin yanı sıra sinyal planlarının (`simulation/net/plans.add.xml`), araç rotalarının, SUMO ayar dosyalarının (`.sumocfg`) ve eşik değerlerinin (`config/thresholds.yaml`) de yeni ağa göre hazırlanması gerekir.
