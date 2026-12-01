# Changelog

## 2.2.0
  * Support the Salesforce OAuth client credentials flow via `client_id`, `client_secret`, `pardot_business_unit_id` and `instance_url` [#59](https://github.com/singer-io/tap-pardot/pull/59)


## 2.1.0
  * Exclude unauthorized (403) streams from the discovery catalog [#57](https://github.com/singer-io/tap-pardot/pull/57)
  * Added `parent-tap-stream-id` metadata, Updated Integration Tests [#54](https://github.com/singer-io/tap-pardot/pull/54)

## 2.0.0
  * Upgrade Python from 3.9 to 3.12 [#56](https://github.com/singer-io/tap-pardot/pull/56)
  * Add unit and integration tests

## 1.4.9
  * Update Visitors stream to pull all visitors, not just "identified" visitors [53](https://github.com/singer-io/tap-pardot/pull/53)
  * Pass comma separated visitor_ids to fetch visits.

## 1.4.8
  * Bump dependency versions for twistlock compliance [#48](https://github.com/singer-io/tap-pardot/pull/48)

## 1.4.7
  * Bump requests from 2.31.0 to 2.32.3 [#45](https://github.com/singer-io/tap-pardot/pull/45)

## 1.4.6
  * Revert P.R #42 [#44](https://github.com/singer-io/tap-pardot/pull/44)

## 1.4.5
  * Prospects Stream Fix Pagination [#42](https://github.com/singer-io/tap-pardot/pull/42)

## 1.4.4
  * Dependabot update [#41](https://github.com/singer-io/tap-pardot/pull/41)

## 1.4.3
  * Reverts back to v1.3.1 PR [#36](https://github.com/singer-io/tap-pardot/pull/36)

## 1.4.2
  * Attempts to fix previous PR [#34](https://github.com/singer-io/tap-pardot/pull/34)

## 1.4.1
  * Attempts to fix previous pr, only modifies `Visits` stream [#32](https://github.com/singer-io/tap-pardot/pull/32)

## 1.4.0
  * Alters Visitors stream to pull all visitors, not just "identified" visitors [#29](https://github.com/singer-io/tap-pardot/pull/29)

## 1.3.1
  * Changes error message [#24](https://github.com/singer-io/tap-pardot/pull/24)

## 1.3.0
  * Add back oauth support with bug fix [#22](https://github.com/singer-io/tap-pardot/pull/22)

## 1.2.0
  * Revert 1.1.0 [#20](https://github.com/singer-io/tap-pardot/pull/20)

## 1.1.0
  * Add oauth support [#18](https://github.com/singer-io/tap-pardot/pull/18)

## 1.0.1
  * Added fields to `visitor_activities` stream [#10](https://github.com/singer-io/tap-pardot/pull/10)

## 1.0.0
  * GA Release

## 0.2.2
  * Fix a naming error of Pardot5xxError

## 0.2.1
  * Retry's 5xx errors from Pardot [#5](https://github.com/singer-io/tap-pardot/pull/5)
