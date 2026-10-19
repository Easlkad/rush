# rush — settle üzerinde çalışan sandbox bilet satışı (flash sale)

> Bu dosya projenin tek kaynak belgesidir. Her oturumda önce bunu, sonra `NOTES.md`'yi oku ve kaldığın yerden devam et.

## Sıra ve bağlam
Vitrin (`D:\Personal\showcase`, lab.easlkad.live) için üçüncü proje grubunun **1.'si**. settle 2026-10-19'da yerelde bitti. Sonraki proje: `D:\Personal\trail` (dağıtık izleme motoru). Gerekçesi kısmen bu proje: rush ile bir istek sekiz motordan geçecek.

settle bir ödeme sağlayıcısıydı. rush onun **gerçek bir müşterisi**: settle'ı dışarıdan, public API'si ve imzalı webhook'larıyla kullanan bir ürün. **Yeni motor yazılmaz** (vitrin kuralı: aynı anda en fazla bir yeni motor). Mevcut motorlarda eksik çıkarsa o repoya küçük, testli bir ekleme yapılır ve orada ayrı commit atılır. settle'a gerekecek eklemeler de böyle yapılır (bkz. Kararlar).

**Yerel kalır:** push, GitHub repo ve Coolify/deploy kullanıcıdadır. Bitti kriteri yerelde sağlanır.

## Amaç
Bilet satışının aynı anda açıldığı anın zor problemlerini küçük ölçekte çözen bir sandbox: fazla satışın önlenmesi, ödemesi gelmeyen rezervasyonun süresinin dolup koltuğun geri dönmesi, yığılmada adil sıra (bekleme odası), kişi başına limit, bot yükü altında doğruluk, dış ödeme sağlayıcısıyla (settle) idempotent entegrasyon ve mutabakat.

Mülakat cümlesi: "500 koltuğa 5000 sanal alıcı aynı saniyede saldırdı. Hiçbir koltuk iki kez satılmadı, kimse iki kez ödemedi, ödemesi düşenin koltuğu geri döndü. Ödemeyi de kendi yazdığım ödeme API'si aldı. Demoda defter liderini satışın ortasında öldürebilirsiniz."

## Motorların görevleri
| Motor | rush'taki görevi |
|---|---|
| **gateway** | Public giriş. Satış anında bekleme odası route'u, `key_limit` ve IP limiti. |
| **throttle** | Bekleme odasının kabul hızı (saniyede N alıcı içeri), kişi/oturum başına checkout limiti. |
| **conveyor** | Her sipariş bir **saga**: koltuğu tut → settle'da ödeme oluştur ve onayla → settle webhook'unu ya da durumunu bekle → bileti kes. Hata olursa telafi edilir (hold'u bırak). Rezervasyon süresi dolma işleri, sanal alıcı yük üreticisi, mutabakat cron'u. |
| **quorum** | **Envanter defteri**: koltuklar/kategoriler quorum'un ledger durum makinesinde hesap olarak tutulur. Koltuğu tutmak pending transfer, satmak post, bırakmak void. settle'daki para modeliyle birebir aynı. Değişmez: boş + tutulan + satılan = kapasite. |
| **settle** | Ödeme sağlayıcı. rush settle'ın public API'sini `Idempotency-Key` ile çağırır, settle'ın imzalı webhook'larını (relay üzerinden) doğrular, kendi siparişlerini settle'a karşı mutabakat eder. |
| **relay** | settle'ın `payment.*` olaylarını rush'ın alıcısına imzalı teslim eder. rush'ın kendi `order.*` olayları da ziyaretçinin webhook kutusuna gidebilir (bkz. Kararlar). |
| **pulse** | rush API'si, envanter düğümleri ve satış durumu izlenir. |

## Kapsam (ilk sürüm)
- **Sahte etkinlikler:** kurgusal sanatçı/mekân adlarıyla birkaç etkinlik. Her etkinliğin kapasitesi ve kategorileri var (bkz. Karar 2: numaralı koltuk ya da kategori stoğu). Gerçek bir etkinlik, şirket ya da bilet sağlayıcısının adı, logosu ya da renkleri kullanılmaz.
- **Satış penceresi:** demo satışı ziyaretçi ya da zamanlayıcı başlatır. Satış açılınca sanal alıcılar (conveyor işleri ya da ayrı bir yük üreticisi) ve ziyaretçinin kendisi aynı anda yarışır.
- **Bekleme odası:** satış açılınca gelen herkes sıra numarası alır. Throttle ile saniyede N kişi içeri alınır, içeri alınana süreli bir giriş token'ı verilir, token'sız checkout reddedilir. Sıra adil olmalı: önce gelen önce girer, bot da insan da aynı kurala tabidir.
- **Rezervasyon:** koltuk tutulur (envanterde pending), süresi var (öneri 2 dk). Süre dolarsa conveyor işi hold'u void eder ve koltuk geri döner. Ödeme sonrası post edilir.
- **Checkout:** `POST /v1/orders` (`Idempotency-Key`), settle'da ödeme. Sonuç webhook ile ya da settle'a durum sorgusuyla öğrenilir. Ödeme belirsiz kalırsa (settle yanıt vermedi) rush settle'a aynı idempotency anahtarıyla sorar. settle'ın bankayla yaptığının aynısı, bir kat yukarıda.
- **Kişi başına limit:** oturum başına en çok K bilet (öneri 4). Eşzamanlı iki checkout bunu aşamaz.
- **Bilet:** satılan koltuk için imzalı (HMAC) bir bilet kodu. "Kapıda doğrula" ekranı aynı kodun ikinci kullanımını reddeder.
- **Mutabakat:** periyodik olarak rush siparişleri (Postgres), envanter defteri (quorum) ve settle'daki ödemeler karşılaştırılır. Ödemesi alınıp bileti kesilmemiş sipariş, bileti kesilip ödemesi olmayan sipariş ve sızan hold gibi uyuşmazlıklar raporlanır, güvenli olanlar düzeltilir (ör. ödemesi başarısız olmuş siparişin hold'u bırakılır, ödemesi alınmış ama kesilmemiş bilet kesilir).
- **İade:** satılan bilet iade edilirse settle'da iade yapılır, koltuk satışa geri döner (opsiyonel, Karar 6).

## Mimari
- Go modülü `github.com/Easlkad/rush`, `D:\Personal\rush`. conveyor, relay, quorum ve throttle'a `replace ../<ad>` ile bağlanır. settle'a **kod olarak değil, HTTP API ile** bağlanır (gerçek bir müşteri gibi). settle'ın Go istemcisi rush içinde yazılır.
- Paketler (öneri): `api` (HTTP, idempotency, auth), `queue` (bekleme odası), `inventory` (ledger istemcisi üstünde envanter), `order` (durum makinesi), `saga` (conveyor adımları + telafiler), `settleclient` (settle API istemcisi + webhook doğrulama), `load` (sanal alıcılar), `reconcile`, `ticket` (imzalı bilet kodu), `web` (panel), `cmd/rush`.
- Veri: siparişler, idempotency kayıtları, oturumlar ve bekleme odası showcase Postgres'inde ayrı şema/rol. Koltuk durumu **yalnız** envanter defterinde, Postgres'te stok kolonu yok.
- Envanter kümesi: Karar 3.
- Panel: Go `html/template` + küçük vanilla JS (settle paneli gibi public API'nin istemcisi), showcase temasıyla uyumlu, CSP sıkı.
- Testler:
  - Envanter: quorum'un deterministik simülasyonunda kaos altında değişmez (boş + tutulan + satılan = kapasite, hiçbir koltuk iki kez post edilmez), lincheck.
  - Satış: gerçek Postgres + conveyor + ledger + **gerçek settle** (test içinde ayağa kalkan) ile uçtan uca. Binlerce eşzamanlı alıcı, her saga adımında çökme, settle'ın bankası zaman aşımında, ledger lideri durdurulup başlatılırken. Beklenen: fazla satış yok, çift ödeme yok, süresi dolan her hold geri dönmüş, mutabakat temiz.
  - Bekleme odası: adalet (sıra numarası ile giriş sırası arasında tutarlılık), token sahteciliği, token tekrar kullanımı.
  - API: idempotency, eşzamanlı aynı istekler, fuzz.

## Kararlar (plan aşamasında kullanıcıya sor)
1. **rush settle'a nasıl tüccar olur:** settle'ın oturumları ziyaretçiye özel ve 1 saatlik. rush'ın kalıcı bir tüccar hesabına ihtiyacı var. Öneri: settle'a küçük bir ekleme. Config ile tanımlanan kalıcı "platform tüccarı" (sabit API key, kendi webhook endpoint'i rush'ın alıcısına, bakiyesi defterde). Her rush ziyaretçisi için arkada bir settle müşteri oturumu ya da tek bir havuz müşteri hesabı. Alternatif: rush her ziyaretçiye görünür bir settle oturumu açar ve ziyaretçi kendi settle panelinde ödemesini de görür (daha "birleşik" demo, daha karmaşık akış).
2. **Envanter modeli:** numaralı koltuk haritası (her koltuk bir hesap; görsel olarak güçlü, defterde binlerce hesap) ya da kategori stoğu (her kategori bir hesap, tutar = adet; daha basit, fazla satış problemi aynı). Öneri: küçük bir mekânda numaralı koltuk (ör. 400 koltuk), haritada canlı renk değişimi.
3. **Envanter kümesi:** settle'ın ledger kümesini paylaşmak (tek küme, iki ürünün hesapları; "lideri öldür" ikisini birden etkiler, bu da etkileyici) ya da rush'a ayrı 3 düğüm (izolasyon; +~300 MB). Öneri: settle'ın kümesini paylaşmak, hesap önekleriyle ayrılmış (`rush_…`). Bellek sınırı yeniden ölçülerek.
4. **Bekleme odası nerede:** rush içinde (throttle ile) ya da gateway'e genel bir "waiting room" özelliği olarak. Öneri: rush içinde, çünkü sıra ürünün iş kuralı. Gateway yalnız global ve key limitini uygular.
5. **Sanal alıcılar:** conveyor işleri olarak rush içinde mi, ayrı bir süreç/container mı. Öneri: ayrı `rush-load` süreci (aynı imaj), satış başına sınırlı ve tek seferde bir satış (global cooldown).
6. **İade ve bilet devri:** ilk sürümde iade var mı? Öneri: iade var (settle'ın iade akışını kullanır), devir yok.
7. **Ziyaretçinin webhook kutusu:** rush'ın `order.*` olaylarını da ziyaretçiye göstermek mi (settle'daki gibi), yoksa yalnız settle → rush webhook'larını mı göstermek. Öneri: yalnız settle → rush teslimlerini göster (akış daha anlaşılır).
8. **Satış ölçeği ve limitler:** etkinlik kapasitesi, sanal alıcı sayısı, rezervasyon süresi, kişi başı bilet, global eşzamanlı satış sayısı, satış cooldown'u.

## Güvenlik ve dürüst sunum (zorunlu)
- Sahte para, sahte etkinlik, gerçek bilet yok. Sayfanın her yerinde "sandbox, gerçek bilet ya da ödeme yok" ibaresi bulunur.
- Gerçek kart verisi asla istenmez. Ödeme settle'ın senaryolarıyla yapılır.
- Hiçbir gerçek bilet platformunun, sanatçının ya da mekânın adı, logosu ya da renkleri kullanılmaz.
- Dışarıya hiç istek gidilmez. settle de lab ağında, internet erişimi yok.
- Sanal alıcı yükü sınırlı ve rate limitli. Bir ziyaretçi sunucuyu doyuracak yük başlatamaz (CPU/bellek limitleri + global cooldown).

## Vitrin demosu
- `rush.easlkad.live` (deploy kullanıcıda). Panel, sırayla:
  1. **Etkinlik ve koltuk haritası:** canlı renkler (boş / tutuldu / satıldı), sayaçlar, "boş + tutulan + satılan = kapasite ✓".
  2. **Satışı başlat:** sanal alıcılar ve ziyaretçi aynı anda. Ziyaretçi bekleme odasında sırasını görür, içeri alınınca koltuk seçip öder.
  3. **Sipariş zaman çizelgesi:** saga adımları, settle ödemesinin durumu, gelen webhook ve imza doğrulaması, settle panelindeki ödemeye link.
  4. **Hata enjeksiyonu** (rate limitli, global cooldown): "satış ortasında defter liderini öldür", "settle'ın bankası zaman aşımına düşsün", "ödemeyi yarıda bırak (rezervasyon süresi dolsun)", "aynı checkout'u iki kez yolla", "webhook alıcısını boz", "mutabakatı şimdi çalıştır".
  5. **Sonuç:** satılan koltuk sayısı = başarılı ödeme sayısı = kesilen bilet sayısı, fazla satış 0, çift ödeme 0, sızan hold 0, mutabakat temiz.
  6. **Kapıda doğrula:** bilet kodu, ikinci kullanım reddi.
- showcase compose'a eklenir: `rush` (+ gerekiyorsa `rush-load`), `showcase-lab` internal ağ, `<<: *hardening`, limitli, internete erişim yok. Gateway arkasında, pulse hedeflerine eklenir. Site kartı + proje sayfası. "How it fits together" diyagramı rush'ı settle'ın üstüne ekleyecek biçimde güncellenir. Yerel port **8090**.

## Çalışma şekli
- Kodu agent yazar. Kullanıcı kod yazmaz ama kararlara hakim olmak ister. Önemli tasarım kararlarında kısa seçenek + öneri sun, **kullanıcının yanıtını bekle**.
- Her aşamanın sonunda kullanıcıya **Türkçe ve kısa** özet: ne yapıldı, kararlar ve nedenleri, nasıl test edildi.
- Her aşama sonunda `NOTES.md`'yi güncelle. Token tasarrufu önemli.
- Git: `D:\Personal` altında kimlik otomatik `Easlkad`. Yerel commit serbest; **push, remote ve deploy yalnız kullanıcı isterse**, sadece `git@github-personal:Easlkad/...`.
- **Sunucu (`barkan`) salt okunur** (bkz. showcase PROJECT.md). Deploy kullanıcıda.

## Aşamalar
1. **Envanter:** koltuk/kategori hesapları quorum ledger'ında (Karar 2, 3), hold/post/void, süre dolma, değişmezler. Deterministik simülasyonda kaos + lincheck. Gerçek düğümlerle istemci testi.
2. **settle entegrasyonu:** settle'a gereken eklemeler (Karar 1; settle reposunda ayrı, testli commit'ler), rush'ın settle istemcisi (idempotent ödeme oluşturma, durum sorgusu, webhook imza doğrulaması). Testlerde gerçek settle.
3. **Sipariş API'si + saga:** oturum, sipariş durum makinesi, idempotency, kişi başı limit, conveyor saga'sı ve telafileri, rezervasyon süresi dolma, bilet kesme ve doğrulama. Her adımda çökme testleri.
4. **Bekleme odası + sanal alıcılar:** sıra, kabul hızı, giriş token'ı, yük üreticisi (Karar 4, 5). Binlerce eşzamanlı alıcıyla doğruluk testi.
5. **Mutabakat + panel:** rush ↔ envanter ↔ settle mutabakatı, panel (harita, satış, zaman çizelgesi, hata enjeksiyonu, sonuç, kapı).
6. **Vitrin entegrasyonu:** showcase PROJECT.md → "Yeni demo ekleme (kontrol listesi)". Compose, gateway route'u ve limitleri, pulse hedefleri, izolasyon testleri, `check-rush.mjs`, site kartı/proje sayfası, diyagram güncellemesi, ölçümler (bellek, CPU, satış hızı). Yerel port **8090**. Deploy notu NOTES.md'ye.
- **Bitti:** ziyaretçi yerelde satışı başlatıp sanal alıcılarla yarışabiliyor ve her hata senaryosunu tetikleyebiliyor. Her satıştan sonra fazla satış 0, çift ödeme 0, sızan hold 0 ve mutabakat (rush ↔ envanter ↔ settle) temiz.

## Kapsam dışı
- Gerçek bilet, gerçek etkinlik, gerçek ödeme, kullanıcı hesapları, kalıcı ziyaretçi verisi.
- Bilet ikinci el pazarı, devir, dinamik fiyatlandırma, çoklu para birimi.
- Gerçek bot tespiti / CAPTCHA (sıra herkese aynı kuralla uygulanır).
- Yeni motor (dağıtık izleme bir sonraki proje: `D:\Personal\trail`).
