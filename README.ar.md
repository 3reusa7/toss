<div dir="rtl">

<div align="center">

![Toss — ملفاتك. أجهزتك. بدون تخزين سحابي.](docs/assets/banner.png)

# Toss

**Toss — ملفاتك. أجهزتك. بدون تخزين سحابي.**

تطبيق سطح مكتب مجاني ومفتوح المصدر لنقل الملفات والمجلدات مباشرةً بين الأجهزة (**Peer-to-Peer**)، مبني بتقنيات **Rust** و**Tauri v2** و**Iroh (QUIC)** و**React/TypeScript**، بواجهة هادئة مستوحاة من الرسم اليدوي بألوان الفحم والأخضر.

<p>
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Setup.exe">
    <img src="https://img.shields.io/badge/Download_for_Windows-Setup.exe_(v0.1.0)-52A68E?style=for-the-badge&logo=windows&logoColor=FFF8E7&labelColor=1F2225" alt="تحميل لويندوز" height="44" />
  </a>
</p>

<p>
  <a href="https://github.com/3reusa7/toss/releases/tag/v0.1.0">جميع التنزيلات (v0.1.0)</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Portable.exe">النسخة المحمولة (Portable)</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64.msi">مثبّت MSI</a>
  &nbsp;·&nbsp;
  <a href="https://github.com/3reusa7/toss/releases/download/v0.1.0/SHA256SUMS.txt">SHA256SUMS.txt</a>
  &nbsp;·&nbsp;
  <a href="./README.md">English README</a>
</p>

<p>
  <a href="https://github.com/3reusa7/toss/releases/tag/v0.1.0"><img src="https://img.shields.io/badge/الإصدار-v0.1.0-52A68E?style=flat-square&labelColor=1F2225" alt="الإصدار v0.1.0" /></a>
  <img src="https://img.shields.io/badge/المنصة-Windows_x64-2F7361?style=flat-square&labelColor=1F2225" alt="ويندوز 64 بت" />
  <a href="./LICENSE"><img src="https://img.shields.io/badge/الترخيص-GPL--3.0-52A68E?style=flat-square&labelColor=1F2225" alt="رخصة GPL-3.0" /></a>
  <img src="https://img.shields.io/badge/اللغات-15_لغة_مدمجة-2F7361?style=flat-square&labelColor=1F2225" alt="15 لغة مدمجة" />
  <img src="https://img.shields.io/badge/مجاني_بالكامل-بدون_إعلانات_أو_حسابات-52A68E?style=flat-square&labelColor=1F2225" alt="مجاني بالكامل بدون إعلانات أو حسابات" />
</p>

</div>

---

## لماذا Toss؟

معظم أدوات مشاركة الملفات ترفع بياناتك إلى خوادم سحابية خارجية، أو تفرض حدودًا على الحجم، أو تطلب إنشاء حساب، أو تقفل المزايا خلف اشتراكات مدفوعة.

**Toss يقدّم حلًا مباشرًا وبسيطًا:**

- **مجاني بالكامل ودائمًا:** دون إعلانات، ودون اشتراكات، ودون حسابات إلزامية، ودون أي تتبع.
- **بدون خوادم تخزين سحابي:** تتدفق الملفات مباشرة من قرص المُرسِل إلى قرص المُستقبِل دون رفعها إلى أي خادم وسيط لحفظها.
- **بدون قيود سحابية على الحجم:** أرسل ملفات كبيرة أو مجلدات كاملة متداخلة بين أجهزتك مباشرة.
- **يعمل محليًا وعبر الإنترنت:** يكتشف الأجهزة على الشبكة المحلية عبر mDNS (حتى بدون إنترنت)، أو يتصل عبر الإنترنت باستخدام بروتوكول Iroh (QUIC) مع تمرير مشفّر عند الحاجة.

---

## صور حقيقية من التطبيق

<table>
  <tr>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-arabic-rtl.png" alt="واجهة الإرسال العربية RTL في Toss" width="100%" /><br />
      <sub><strong>واجهة عربية متكاملة (RTL)</strong> — تبديل فوري لاتجاه الواجهة دون إعادة تشغيل.</sub>
    </td>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-send.png" alt="شاشة الإرسال في Toss" width="100%" /><br />
      <sub><strong>الإرسال</strong> — اسحب الملفات أو المجلدات وأفلتها، أو أضف كلمة سر اختيارية، ثم انسخ كود <code>TOSS-...</code>.</sub>
    </td>
  </tr>
  <tr>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-receive.png" alt="شاشة الاستقبال في Toss" width="100%" /><br />
      <sub><strong>الاستقبال</strong> — الصق كود <code>TOSS-...</code>، عاين الملفات قبل الحفظ، واستأنف النقل إذا توقف.</sub>
    </td>
    <td align="center" width="50%">
      <img src="docs/assets/screenshot-settings.png" alt="شاشة الإعدادات في Toss" width="100%" /><br />
      <sub><strong>الإعدادات</strong> — اختيار مجلد الحفظ، 15 لغة دون إنترنت، وضع الشبكة المحلية، الوضع السري، ورابط المُرحِّل المخصص.</sub>
    </td>
  </tr>
</table>

---

## أبرز المميزات

- **نقل مباشر P2P عبر QUIC (Iroh 1.7):** ينشئ اتصالًا مشفرًا مباشرًا بين الجهازين باستخدام الاكتشاف المحلي (mDNS) وDNS، مع تمرير مشفّر تلقائي عبر مُرحِّلات Iroh العامة المجانية عند وجود جدران نارية صارمة.
- **تكلفة تشغيل صفرية بالكامل:** يعتمد حصريًا على إعدادات Iroh مفتوحة المصدر (`RelayMode::Default`) دون أي مفاتيح API أو حسابات أو خدمات مدفوعة، مع خيار تحديد **رابط مُرحِّل مخصص (Custom relay URL)** إذا أردت تشغيل خادمك الخاص.
- **شفافية في أداء التمرير:** النقل عبر الشبكة المحلية أو الاتصال المباشر يتم مباشرة بين أجهزتك. عند تعذر اختراق NAT واضطرار الاتصال لاستخدام المُرحِّلات العامة المجانية، تعتمد السرعة على ضغط المُرحِّل العام وبعده الجغرافي؛ ويمكنك تفعيل **الشبكة المحلية فقط** على نفس الشبكة أو استخدام مُرحِّل مخصص.
- **تحقق فوري بالتدفق عبر BLAKE3:** يحسب بصمة كل جزء (Chunk) وبصمة نهاية الملف أثناء النقل مباشرة دون تأخير التجهيز، مما يحافظ على الملف الأصلي بنسبة 100%.
- **كفاءة مع المجلدات والملفات الصغيرة:** تجهيز متوازٍ وتجميع للملفات الصغيرة لتقليل الحمل، مع دعم المسارات الطويلة في ويندوز (`\\?\`) التي تتجاوز 260 حرفًا.
- **إيقاف واستئناف على مستوى البايت:** حفظ التقدم الجزئي في ملفات `.part` وإكمال النقل من آخر بايت متحقق منه باستخدام BLAKE3.
- **تشفير اختياري بكلمة سر:** حماية الجلسة بتشفير طرف-إلى-طرف عبر **Argon2id** و**AES-256-GCM**.
- **أكواد نقل قصيرة (`TOSS-...`):** مع خيار انتهاء صلاحية الكود بعد استلام واحد، ومسح تلقائي للحافظة بعد النسخ.
- **الوضع السري (بدون أرشيف):** إرسال واستقبال الملفات دون كتابة أي سجل في قاعدة بيانات SQLite المحلية.
- **15 لغة مدمجة بالكامل دون إنترنت:** كشف تلقائي للغة النظام عند التشغيل الأول مع دعم فوري لـ RTL وLTR.

---

## طريقة الاستخدام

### إرسال الملفات أو المجلدات
1. افتح تبويب **إرسال** في Toss.
2. *(اختياري)* اضغط على أيقونة القفل لحماية النقل بكلمة سر.
3. اسحب الملفات أو المجلد وأفلته داخل المنطقة المخصصة، أو اضغط **اختر ملفات** / **اختر مجلدًا**.
4. انسخ كود `TOSS-...` وأرسله إلى الطرف الآخر، وأبقِ البرنامج مفتوحًا حتى يكتمل النقل.

### استقبال الملفات
1. افتح تبويب **استقبال** في Toss.
2. الصق كود `TOSS-...` (أو اضغط أيقونة اللصق / `Ctrl+V`).
3. إذا كانت الجلسة محمية بكلمة سر، أدخلها لفتح معاينة الملفات.
4. تأكد من مجلد الحفظ ثم اضغط **حفظ**.

---

## التحميل والتثبيت (Windows x64)

حمّل النسخة المناسبة مباشرة من صفحة [**الإصدارات على GitHub (`v0.1.0`)**](https://github.com/3reusa7/toss/releases/tag/v0.1.0):

| الحزمة | النوع | مناسبة لـ | رابط التحميل المباشر |
| :--- | :--- | :--- | :--- |
| `Toss_v0.1.0_Windows_x64_Setup.exe` | مثبّت NSIS | معظم مستخدمي ويندوز (موصى به) | [تحميل Setup.exe](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Setup.exe) |
| `Toss_v0.1.0_Windows_x64.msi` | مثبّت Windows (MSI) | التثبيت القياسي أو الإداري | [تحميل MSI](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64.msi) |
| `Toss_v0.1.0_Windows_x64_Portable.exe` | ملف تنفيذي محمول | التشغيل الفوري بدون تثبيت | [تحميل Portable.exe](https://github.com/3reusa7/toss/releases/download/v0.1.0/Toss_v0.1.0_Windows_x64_Portable.exe) |
| `SHA256SUMS.txt` | بصمات التحقق | التحقق من سلامة الملفات | [تحميل SHA256SUMS.txt](https://github.com/3reusa7/toss/releases/download/v0.1.0/SHA256SUMS.txt) |

### التحقق من سلامة الملفات (SHA-256)
```powershell
certutil -hashfile Toss_v0.1.0_Windows_x64_Setup.exe SHA256
```

> **ملاحظة حول Windows SmartScreen:** نظرًا لكون هذا الإصدار مفتوح المصدر ومستقلًا دون شهادة توقيع رقمي تجارية (EV) حاليًا، قد يعرض ويندوز رسالة *"Windows protected your PC"* عند التشغيل الأول. يمكنك الضغط على **More info ← Run anyway**، أو التحقق من تطابق البصمة مع `SHA256SUMS.txt` أو البناء من المصدر مباشرة.

---

## الخصوصية والتشفير

| الطبقة | آلية العمل في Toss |
| :--- | :--- |
| **تشفير النقل** | اتصال **QUIC + TLS 1.3** عبر Iroh 1.7 بمفاتيح **Ed25519** مؤقتة تُولَّد لكل جلسة نقل. |
| **التشفير بكلمة سر (اختياري)** | اشتقاق المفاتيح عبر **Argon2id** (`19 MiB`، تكراران، مسار واحد) ← مفاتيح **BLAKE3** معزولة النطاق ← تشفير مصادق **AES-256-GCM**، مع مسح تلقائي للمفاتيح من الذاكرة (`ZeroizeOnDrop`). |
| **سلامة البيانات** | فحص كل جزء ونهاية الملف عبر **BLAKE3**. |
| **حماية النظام والملفات** | تنقية صارمة للمسارات لمنع `..` والمسارات المطلقة وNTFS Alternate Data Streams (`:`) وأسماء الأجهزة المحجوزة والروابط الرمزية (symlinks/junctions)، مع إضافة وسم Mark-of-the-Web (`ZoneId=3`) على ويندوز. |
| **البيانات المحلية والسجلات** | يُحفظ الأرشيف محليًا فقط في SQLite (ويتوقف تمامًا عند تفعيل **الوضع السري**). كما تُحفظ سجلات تشخيصية محلية بحجم أقصى `2 MiB` في `%LOCALAPPDATA%\Toss\toss.log`. |
| **التتبع والحسابات** | **لا يوجد أي تتبع أو تحليلات أو حسابات.** |

لمزيد من التفاصيل والإبلاغ عن الثغرات الأمنية، راجع [SECURITY.md](./SECURITY.md).

---

## البناء من المصدر

```bash
git clone https://github.com/3reusa7/toss.git
cd toss
npm install
npm run test:i18n
npm run build
cargo test --manifest-path src-tauri/Cargo.toml --release
npm run tauri build
```

*(يتطلب Node.js 20+، وRust 1.91+، وأدوات C++ Build Tools وWebView2 على ويندوز.)*

---

## سجل التغييرات والترخيص

- راجع [CHANGELOG.md](./CHANGELOG.md) لتفاصيل الإصدار.
- المشروع مرخص بموجب **GNU General Public License v3.0 (`GPL-3.0`)** — راجع [LICENSE](./LICENSE).

</div>
