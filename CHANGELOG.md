# Changelog

## [0.4.0](https://github.com/MementoRC/hb-remote-iface/compare/v0.3.0...v0.4.0) (2026-12-03)


### ⚠ BREAKING CHANGES

* **hb_compat:** ETopicPublisher.send() now raises RuntimeError when the gateway is not running and propagates publish errors, matching upstream, instead of silently dropping the message.

### Features

* **hb_compat:** upstream contract parity for messages and mqtt exports ([#66](https://github.com/MementoRC/hb-remote-iface/issues/66)) ([ebaa21b](https://github.com/MementoRC/hb-remote-iface/commit/ebaa21b7b64eac8d937b52422b3e34f77f5d279e))


### Bug Fixes

* address codex review findings on promotion [#68](https://github.com/MementoRC/hb-remote-iface/issues/68) ([#69](https://github.com/MementoRC/hb-remote-iface/issues/69)) ([52f7906](https://github.com/MementoRC/hb-remote-iface/commit/52f7906a8d4883d86e9b3cbf9deeba1c2b8c24d7))
