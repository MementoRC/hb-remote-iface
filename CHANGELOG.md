# Changelog

## [0.5.0](https://github.com/MementoRC/hb-remote-iface/compare/v0.4.0...v0.5.0) (2026-12-08)


### ⚠ BREAKING CHANGES

* **hb_compat:** ETopicPublisher.send() now raises RuntimeError when the gateway is not running and propagates publish errors, matching upstream, instead of silently dropping the message.

### Features

* **external:** port 9 user-facing publisher/listener/factory classes from main hummingbot ([#6](https://github.com/MementoRC/hb-remote-iface/issues/6)) ([39ad9b5](https://github.com/MementoRC/hb-remote-iface/commit/39ad9b507a4059e8986e0d0cd2840549a5acd445))
* **hb_compat:** drop-in ETopicPublisher and MQTTGateway.main() ([#44](https://github.com/MementoRC/hb-remote-iface/issues/44)) ([841c57d](https://github.com/MementoRC/hb-remote-iface/commit/841c57d4bbc66db128e8e381d29f00d70ff0b92e)), closes [#43](https://github.com/MementoRC/hb-remote-iface/issues/43)
* **hb_compat:** drop-in MQTTGateway for the hummingbot core ([#42](https://github.com/MementoRC/hb-remote-iface/issues/42)) ([0c090bf](https://github.com/MementoRC/hb-remote-iface/commit/0c090bf393083da63b5e2f494dd3bec887a2531d)), closes [#41](https://github.com/MementoRC/hb-remote-iface/issues/41)
* **hb_compat:** host-side adapter + create_gateway factory ([7e725d5](https://github.com/MementoRC/hb-remote-iface/commit/7e725d5e3fda7f0d3b693f2996f01c48f96d3a51))
* **hb_compat:** host-side adapter + create_gateway factory ([5a7038d](https://github.com/MementoRC/hb-remote-iface/commit/5a7038d803d3ea557b0ac77a812c2642b8efd9ee))
* **hb_compat:** upstream contract parity for messages and mqtt exports ([#66](https://github.com/MementoRC/hb-remote-iface/issues/66)) ([ebaa21b](https://github.com/MementoRC/hb-remote-iface/commit/ebaa21b7b64eac8d937b52422b3e34f77f5d279e))
* **logging:** migrate ad-hoc loggers onto hb-logger via hb_compat ([#16](https://github.com/MementoRC/hb-remote-iface/issues/16)) ([#17](https://github.com/MementoRC/hb-remote-iface/issues/17)) ([26b9817](https://github.com/MementoRC/hb-remote-iface/commit/26b9817de9dd742e7e8643e390017cf622341e75))
* Phase 2 _commlib/ private wrapper layer ([0449ac9](https://github.com/MementoRC/hb-remote-iface/commit/0449ac9143f642d03d6a386528c2921c9622a87e))
* Phase 2 _commlib/ private wrapper layer ([9486fca](https://github.com/MementoRC/hb-remote-iface/commit/9486fca34fd3a71f1ad86e5216ac1a45b9526831))
* Phase 3 protocols/ contracts layer ([924b641](https://github.com/MementoRC/hb-remote-iface/commit/924b641d3f52fabc7719149996a7fff649ab763f))
* Phase 3 protocols/ contracts layer ([6477278](https://github.com/MementoRC/hb-remote-iface/commit/6477278ae4c8f125cc3fc9870391b27cbc039b2f))
* Phase 4a gateway core (MQTTGateway + MQTTCommands) ([35fc9ba](https://github.com/MementoRC/hb-remote-iface/commit/35fc9baa373883574dcde1fc289d75f06332e57d))
* Phase 4a gateway core (MQTTGateway + MQTTCommands) ([c354a62](https://github.com/MementoRC/hb-remote-iface/commit/c354a62d599a3b157b22d918ee936b7b963688f1))
* Phase 4b gateway components (5 classes + singleton-bleed regression) ([cb1729a](https://github.com/MementoRC/hb-remote-iface/commit/cb1729aedc42d9702a19db59b3c92ef22e03a608))
* Phase 4b gateway components (5 classes + singleton-bleed test) ([1e8bd97](https://github.com/MementoRC/hb-remote-iface/commit/1e8bd97c79f0c941ae70f70387f2fc6e61d6daaf))


### Bug Fixes

* **#13:** migrate NodeContext callback registries onto canonical event_bus ([#15](https://github.com/MementoRC/hb-remote-iface/issues/15)) ([a25038b](https://github.com/MementoRC/hb-remote-iface/commit/a25038bd1c52a0347f058f6347f3753ecc87326a))
* address codex review findings on promotion [#68](https://github.com/MementoRC/hb-remote-iface/issues/68) ([#69](https://github.com/MementoRC/hb-remote-iface/issues/69)) ([52f7906](https://github.com/MementoRC/hb-remote-iface/commit/52f7906a8d4883d86e9b3cbf9deeba1c2b8c24d7))
* **ci:** bootstrap the release tag on first promotion ([#79](https://github.com/MementoRC/hb-remote-iface/issues/79)) ([f3a1eb6](https://github.com/MementoRC/hb-remote-iface/commit/f3a1eb655327844ffb3cc2f28b400330af510806))
* **ci:** bump ci-framework to v2.9.9 (pixi 0.49 -&gt; 0.74) ([#20](https://github.com/MementoRC/hb-remote-iface/issues/20)) ([0e7e34a](https://github.com/MementoRC/hb-remote-iface/commit/0e7e34ab4c4923c71f74eed98131cf5ea44efb44))
* **ci:** declare commlib-py and paho-mqtt in pixi.toml ([5523c6c](https://github.com/MementoRC/hb-remote-iface/commit/5523c6c7f6eb5685be02aeadc752009dd7adad93))
* **ci:** gate mypy in CI via the quality task ([#22](https://github.com/MementoRC/hb-remote-iface/issues/22)) ([0100f24](https://github.com/MementoRC/hb-remote-iface/commit/0100f240a9a5f5bfb0f88047eebe6d3df56a2904))
* **ci:** harden promotion tagging; Branch Policy workflow (round 5) ([#76](https://github.com/MementoRC/hb-remote-iface/issues/76)) ([d3cd8f3](https://github.com/MementoRC/hb-remote-iface/commit/d3cd8f3095575259ac04b4a121fcbd1745a2841e))
* **ci:** harden the main-only release tagging step ([#73](https://github.com/MementoRC/hb-remote-iface/issues/73)) ([9063076](https://github.com/MementoRC/hb-remote-iface/commit/9063076eb1c5e7ed007e06d5f40f606c3aee65f7))
* **ci:** make `check` actually exercise the 90% coverage gate ([#18](https://github.com/MementoRC/hb-remote-iface/issues/18)) ([cc8d410](https://github.com/MementoRC/hb-remote-iface/commit/cc8d4104447c452b4f750100ab1ac0fb5d03cf5a))
* **ci:** match release PR title by suffix when relabeling tagged release ([#70](https://github.com/MementoRC/hb-remote-iface/issues/70)) ([31db110](https://github.com/MementoRC/hb-remote-iface/commit/31db1101a058ee29eb851470fdc3b6ab492e860e))
* **ci:** pin commlib-isolation job actions by SHA (Scorecard) ([54ddb5c](https://github.com/MementoRC/hb-remote-iface/commit/54ddb5ca632135c8bb95b10d33918937ec9a2de0))
* **ci:** tag the development parent of the promotion merge ([#74](https://github.com/MementoRC/hb-remote-iface/issues/74)) ([d814d6b](https://github.com/MementoRC/hb-remote-iface/commit/d814d6b3fc6bf3cc1d8c6fbb97358c8cc6538502))
* **deps:** drop unused commlib-py and paho-mqtt, require aiomqtt&gt;=2.5 ([#31](https://github.com/MementoRC/hb-remote-iface/issues/31)) ([#32](https://github.com/MementoRC/hb-remote-iface/issues/32)) ([5aaf10a](https://github.com/MementoRC/hb-remote-iface/commit/5aaf10a29922b3a64229b2e01d85490239a85a4f))
* **hb_compat:** lint and format compliance ([f0ff401](https://github.com/MementoRC/hb-remote-iface/commit/f0ff4016ba306fcb3e2275f5c2daa7bf9bbf92a0))
* **hb_compat:** resolve adapter strategy via trading_core ([#71](https://github.com/MementoRC/hb-remote-iface/issues/71)) ([4220bb4](https://github.com/MementoRC/hb-remote-iface/commit/4220bb40e213e52748bd67f7ed9f25650d3a93f9))
* **node_context:** dispatch only to most-specific matching subscriber ([#14](https://github.com/MementoRC/hb-remote-iface/issues/14)) ([278fb5b](https://github.com/MementoRC/hb-remote-iface/commit/278fb5b7f4430de8bfc40afbf7d478338838ee1c))
* tighten ruff pin from &gt;=0.15.10 to exact =0.15.10 ([#7](https://github.com/MementoRC/hb-remote-iface/issues/7)) ([a35235b](https://github.com/MementoRC/hb-remote-iface/commit/a35235bb402d000f24590f5e369fe7c45c14dcb7))
* **types:** make mypy clean under strict mode ([#21](https://github.com/MementoRC/hb-remote-iface/issues/21)) ([68ea8cb](https://github.com/MementoRC/hb-remote-iface/commit/68ea8cbaae069aaf208f657ff3e89469c54e9d64))

## [0.4.0](https://github.com/MementoRC/hb-remote-iface/compare/v0.3.0...v0.4.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* **hb_compat:** ETopicPublisher.send() now raises RuntimeError when the gateway is not running and propagates publish errors, matching upstream, instead of silently dropping the message.

### Features

* **hb_compat:** upstream contract parity for messages and mqtt exports ([#66](https://github.com/MementoRC/hb-remote-iface/issues/66)) ([ebaa21b](https://github.com/MementoRC/hb-remote-iface/commit/ebaa21b7b64eac8d937b52422b3e34f77f5d279e))


### Bug Fixes

* address codex review findings on promotion [#68](https://github.com/MementoRC/hb-remote-iface/issues/68) ([#69](https://github.com/MementoRC/hb-remote-iface/issues/69)) ([52f7906](https://github.com/MementoRC/hb-remote-iface/commit/52f7906a8d4883d86e9b3cbf9deeba1c2b8c24d7))
