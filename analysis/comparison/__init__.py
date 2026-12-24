"""Sabit ve adaptif kontrol karşılaştırmasının parçaları.

Her modül tek iş yapar:
  metrics     göstergeler, koşu kimliği ve iki modun karşılaştırması (yalnız hesap)
  traffic     trafik CSV'sini okur, senaryo başına karşılaştırır
  trips       SUMO tripinfo.xml'i okur, aynı araçları karşılaştırır
  clickhouse  SQL dosyasını böler, ClickHouse'a sorgu gönderir
  system      sistem metriklerini toplar
  sections    sonuçları Markdown bölümlerine çevirir
  charts      grafikleri çizer
  output      çıktı klasörüne yazar
  report      parçaları sırayla çalıştırır
Giriş noktası: analysis/compare.py
"""
