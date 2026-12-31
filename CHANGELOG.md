# Changelog

## [0.6.3](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.6.2...pipeline_machines/v0.6.3) (2026-12-31)


### Bug Fixes

* **deps:** raise the priority-machines floor to 0.7.2 ([3121e44](https://github.com/seuros/pipeline_machines/commit/3121e44b775600a1387de0d7244de9fe1ca71bb8))
* **deps:** require magnus 0.10 and matryona-machines 0.8 ([c5011d5](https://github.com/seuros/pipeline_machines/commit/c5011d5ea565c1eab67f0869058a16deab95696c))

## [0.6.2](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.6.1...pipeline_machines/v0.6.2) (2026-12-28)


### Bug Fixes

* dispatch jobs in one pass ([35cacdd](https://github.com/seuros/pipeline_machines/commit/35cacdd80086eb24c6617ee1601596239e52f51e))

## [0.6.1](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.6.0...pipeline_machines/v0.6.1) (2026-11-16)


### Bug Fixes

* fix wrapped classes at load so building a value runs no Ruby ([4350d72](https://github.com/seuros/pipeline_machines/commit/4350d7247978463f92b95b4f3ffc5d67d28aaeab))

## [0.6.0](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.5.1...pipeline_machines/v0.6.0) (2026-11-16)


### ⚠ BREAKING CHANGES

* drop flow-machines and JobId ordering from the stage core

### Features

* drop flow-machines and JobId ordering from the stage core ([3199deb](https://github.com/seuros/pipeline_machines/commit/3199deb0c3be71691853823b677f68d4572f1888))

## [0.5.1](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.5.0...pipeline_machines/v0.5.1) (2026-11-14)


### Bug Fixes

* **deps:** require matryona-machines &gt;= 0.4, build the Array refusal message lazily ([018a7c5](https://github.com/seuros/pipeline_machines/commit/018a7c5fffbb0c5cdf1b30708e82257d8230ca8f))

## [0.5.0](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.4.0...pipeline_machines/v0.5.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* read dispatch eligibility with matryona boolean and symbols! tables

### Features

* read dispatch eligibility with matryona boolean and symbols! tables ([1a0277f](https://github.com/seuros/pipeline_machines/commit/1a0277fca61387943489342d75cf581ea7623cd2))

## [0.4.0](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.3.0...pipeline_machines/v0.4.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* adopt matryona-machines 0.2 (exact arrays, symbols!, frozen-first)

### Features

* adopt matryona-machines 0.2 (exact arrays, symbols!, frozen-first) ([03b71fd](https://github.com/seuros/pipeline_machines/commit/03b71fd395634745db31f90a308f81c7751c4019))

## [0.3.0](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.2.0...pipeline_machines/v0.3.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* seal Dispatch and Reaped, resolve classes at load, re-check frozen before keeping

### Features

* seal Dispatch and Reaped, resolve classes at load, re-check frozen before keeping ([4bed337](https://github.com/seuros/pipeline_machines/commit/4bed3379156c750d3acaff788de552977f41df3f))

## [0.2.0](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.1.4...pipeline_machines/v0.2.0) (2026-11-13)


### ⚠ BREAKING CHANGES

* converted to the fleet conventions. One exhaustive Refusal per crate, Result from every operation that can refuse, a refusal changes nothing, provable idempotent repeats are honoured, Ruby mirrors the core. No compatibility aliases. Requires flow-machines >= 0.3 and priority-machines >= 0.4. JobId is a scoped u64 issued through periscope-machines; Ruby job ids are Integers.

### Features

* one Refusal, scoped job ids, atomic fan_out into a buffer, and lane eligibility in Ruby ([6ae6fd4](https://github.com/seuros/pipeline_machines/commit/6ae6fd428bea3f67463ce3bb49862fa7c59259c2))

## [0.1.4](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.1.3...pipeline_machines/v0.1.4) (2026-11-06)


### Bug Fixes

* extract has_queued lane check ([8c9510f](https://github.com/seuros/pipeline_machines/commit/8c9510fbd5987c2d2f9d4c653ad7aff983e30955))

## [0.1.3](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.1.2...pipeline_machines/v0.1.3) (2026-11-06)


### Bug Fixes

* crates.io keywords and categories for the core ([f308575](https://github.com/seuros/pipeline_machines/commit/f30857529c4ac61c145128710bb916770699f760))

## [0.1.2](https://github.com/seuros/pipeline_machines/compare/pipeline_machines/v0.1.1...pipeline_machines/v0.1.2) (2026-11-06)


### Bug Fixes

* keep test sources out of the packaged gem and crate ([cd46e0d](https://github.com/seuros/pipeline_machines/commit/cd46e0d8adb4868270b1278fb7cd24c001c89c72))

## [0.1.1](https://github.com/seuros/pipeline_machines/compare/pipeline_machines-v0.1.0...pipeline_machines/v0.1.1) (2026-11-06)


### Features

* initial extraction ([5e3f8da](https://github.com/seuros/pipeline_machines/commit/5e3f8dadd4cb7159e5fcbdf64a0c8d2de110c680))


### Bug Fixes

* name the gemspec block spec so the release workflow detects the extension ([4a86b80](https://github.com/seuros/pipeline_machines/commit/4a86b80992c296d0157d5488daea23c1295665c4))
