-- Oturum 6 | Ödev: bir hafta önceyle karşılaştırma
-- Bu dosyayı siz dolduruyorsunuz. Çalıştırma, terminalde depo kökünden:
--   bash oturumlar/06/spark.sh -f spark/kopru_haftalik.sql
-- Dosya kendi başına çalışır: ikinci kez çalıştığında aynı tabloyu verir.

-- Adım 1. lake.gold.kopru_haftalik tablosu
-- Kaynak: lake.gold.kopru_saatlik. Her köprü, gün ve saat için bir satır. Kolonlar:
--   kopru, tarih, saat, ort_arac  kaynak tablodaki gibi
--   gecen_hafta                   aynı köprüde, 7 gün önce, aynı saatteki ort_arac
--   fark                          ort_arac - gecen_hafta, bir ondalıkla
-- 7 gün önceki satırı olmayan satırlar tabloya girmez.

CREATE OR REPLACE TABLE lake.gold.kopru_haftalik
USING iceberg
AS
SELECT b.kopru, b.tarih, b.saat, b.ort_arac,
       g.ort_arac AS gecen_hafta,
       round(b.ort_arac - g.ort_arac, 1) AS fark
FROM lake.gold.kopru_saatlik b
JOIN lake.gold.kopru_saatlik g
  ON b.kopru = g.kopru
 AND b.saat = g.saat
 AND g.tarih = date_sub(b.tarih, 7);

-- Adım 2. Bakım ekibinin sorusu: gece 03.00'te trafiği haftadan haftaya en çok oynayan köprü
-- Her köprü için saat 3 satırlarında fark'ın mutlak değerinin ortalaması (abs), büyükten küçüğe.

SELECT kopru, round(avg(abs(fark)), 1) AS ort_oynama
FROM lake.gold.kopru_haftalik
WHERE saat = 3
GROUP BY kopru
ORDER BY ort_oynama DESC;

-- Performans notu. Her sorunun altındaki Cevap satırını doldurun; satırlar -- ile başlar.
-- 1. Spark Adım 1'deki join için hangi stratejiyi seçti? Planın hangi satırında gördünüz, neden bu stratejiyi seçti?
-- Cevap: Planda <EXPLAIN çıktısındaki join satırı, örn. BroadcastHashJoin ...> satırında gördüm.
-- Spark <BroadcastHashJoin / SortMergeJoin> seçti. lake.gold.kopru_saatlik yalnızca 40.083 satır,
-- .files tablosuna göre toplam <X> KB; bu boyut Spark'ın yayın eşiğinin (varsayılan 10 MB)
-- <altında / üstünde>. Küçük taraf tüm yürütücülere kopyalanabildiği için büyük tarafı
-- karıştırmaya (shuffle) gerek kalmıyor.
-- 2. lake.gold.kopru_haftalik kaç dosyadan oluşuyor? Bu tabloya partition ekler miydiniz? Neden?
-- Cevap: Tablo <N> dosyadan oluşuyor, ortalama <Y> KB. Partition eklemezdim: tablo 37.226 satırlık
-- küçük bir tablo, partition onu çok küçük dosyalara bölerdi. Uygulama 4'te <kendi sonucun,
-- örn. partition'lı tablonun dosya sayısı ve ortalama KB'si> gördüğümüz gibi küçük dosyalar
-- sorguda dosya açma ve metadata maliyetini artırır, kazandırdığı bir şey de yok.
-- 3. Adım 2'nin sonucuna göre bakım ekibi geçen haftanın gece trafiğine hangi köprüde en az güvenebilir?
-- Cevap: <Adım 2 çıktısında en üstteki köprü>, çünkü saat 3'te haftadan haftaya ortalama mutlak
-- oynaması en yüksek (<Z> araç).