# Changelog

## [0.2.0](https://github.com/hasansezertasan/litestar-faststream/compare/v0.1.0...v0.2.0) (2026-12-02)


### ⚠ BREAKING CHANGES

* drop Python 3.10 support ([#171](https://github.com/hasansezertasan/litestar-faststream/issues/171))

### 🚀 Features

* add Python 3.15 support ([#181](https://github.com/hasansezertasan/litestar-faststream/issues/181)) ([ceca740](https://github.com/hasansezertasan/litestar-faststream/commit/ceca740358224a25112260adf11724867c7f9d98))


### 🐛 Bug Fixes

* declare JSONBody on example request bodies for Litestar 2.25 ([#177](https://github.com/hasansezertasan/litestar-faststream/issues/177)) ([197d1be](https://github.com/hasansezertasan/litestar-faststream/commit/197d1be99073a5cb7e960d5e2b20440df33df214))
* **deps:** raise otel extra floor to 1.45.2 for CVE-2026-126360 ([#176](https://github.com/hasansezertasan/litestar-faststream/issues/176)) ([3ed57d7](https://github.com/hasansezertasan/litestar-faststream/commit/3ed57d7c34f61750d468b6cc6a96d45443a60ac6))


### 🧪 Tests

* raise coverage target to 99% and cover src gaps ([#162](https://github.com/hasansezertasan/litestar-faststream/issues/162)) ([ad9c7f3](https://github.com/hasansezertasan/litestar-faststream/commit/ad9c7f35789f0dbd55fcb51571893199663085fe))


### 🔧 Chores

* drop Python 3.10 support ([#171](https://github.com/hasansezertasan/litestar-faststream/issues/171)) ([f51ef7f](https://github.com/hasansezertasan/litestar-faststream/commit/f51ef7fde21c52034ca8aae7b731b6ecdf5715f6))

## 0.1.0 (2026-10-18)


### 🚀 Features

* adopt copier-pyproject v1.12.0 with rulesets and required smoke ([#148](https://github.com/hasansezertasan/litestar-faststream/issues/148)) ([7ca0eaa](https://github.com/hasansezertasan/litestar-faststream/commit/7ca0eaa6e8368bcca5a2077bc899b31a3dba8ee0))
* scaffold litestar-faststream plugin ([19ac230](https://github.com/hasansezertasan/litestar-faststream/commit/19ac23078d29acfafb635fa6b1c1bedccf57be43))
* scaffold litestar-faststream plugin ([c93abf1](https://github.com/hasansezertasan/litestar-faststream/commit/c93abf19dbb587673a83b8e5dba2809a751edd01))


### 🐛 Bug Fixes

* defer handler mock lookup until under a test broker ([#158](https://github.com/hasansezertasan/litestar-faststream/issues/158)) ([6d5ebef](https://github.com/hasansezertasan/litestar-faststream/commit/6d5ebef7040eeaa7992499cb3a1ffde3a56636bc))
* remove Task Completed Checker from required status checks ([#161](https://github.com/hasansezertasan/litestar-faststream/issues/161)) ([ae1bc1f](https://github.com/hasansezertasan/litestar-faststream/commit/ae1bc1f402174ffb43c7441566918b1229a6c756))
* restore green CI after dependency bumps ([#22](https://github.com/hasansezertasan/litestar-faststream/issues/22)) ([5d7bfdb](https://github.com/hasansezertasan/litestar-faststream/commit/5d7bfdb9e79de755dab22bce459c4336dc46e788))
* restore Ruff 0.16 CI compatibility ([#92](https://github.com/hasansezertasan/litestar-faststream/issues/92)) ([5bf84b5](https://github.com/hasansezertasan/litestar-faststream/commit/5bf84b500dc2c4994b33dce3007cc90e7fc69bf4))


### 📝 Documentation

* Add CLAUDE.md and README stub ([9dd5a09](https://github.com/hasansezertasan/litestar-faststream/commit/9dd5a09c151f6b422b6f96b2a4c3ba6d7c2b70cf))
* resolve CONTRIBUTING template TODO markers ([#157](https://github.com/hasansezertasan/litestar-faststream/issues/157)) ([b2d2cc8](https://github.com/hasansezertasan/litestar-faststream/commit/b2d2cc88763afaabf2d4004e1f4a5facc1382a26))


### 🛠 Build

* **deps-dev:** bump the pip group with 2 updates ([7577b1d](https://github.com/hasansezertasan/litestar-faststream/commit/7577b1d01cf4e45477fa9518934b5f12aab41caf))
* **deps-dev:** bump the pip group with 2 updates ([4fab42e](https://github.com/hasansezertasan/litestar-faststream/commit/4fab42e9128e500b2a9e7820bdd5e9477e6e91f9))
* **deps:** bump the pip group with 2 updates ([#21](https://github.com/hasansezertasan/litestar-faststream/issues/21)) ([5a738b4](https://github.com/hasansezertasan/litestar-faststream/commit/5a738b404c13312bc6fb261558c396970155b844))
* **deps:** bump the pip group with 5 updates ([0463672](https://github.com/hasansezertasan/litestar-faststream/commit/0463672524a9d20ed5b2828cdb7ae543af96d34e))
* **deps:** bump the pip group with 5 updates ([c20a6c5](https://github.com/hasansezertasan/litestar-faststream/commit/c20a6c55cce1ecefb383cb5d9e28cd73254d3459))


### 👷 CI

* adopt shared renovate preset and drop dependabot ([#23](https://github.com/hasansezertasan/litestar-faststream/issues/23)) ([805d1d3](https://github.com/hasansezertasan/litestar-faststream/commit/805d1d380dcb1e19c20683ab7735723281992c86))
