# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

## 10.0.2

Release tag `ocp-v10.0.2`.

### Changed

* Include OPM v1.67.0, v1.69.0, v1.73.0, and v1.74.0 in the base image for
  OpenShift 4.23 and 5.0 through 5.2, as first shipped in `ocp-v10.0.1-1`.

### Fixed

* Retry failed ORAS pulls of `index.db` artifacts with exponential backoff. Remove incomplete
  downloads and stop immediately when the registry confirms an artifact is missing.
* Retry transient Skopeo copy failures during staging and digest-preserving publication.
  Skopeo and IIB share one retry limit and timeout for each copy.

## 10.0.1

Tagged `ocp-v10.0.1`.

### Security

* Redact credentials embedded in URLs from worker logs, error messages, and Celery task
  argument representations.

### Changed

* Delete the GitLab source branch after closing or merging a merge request, including
  requesting source branch removal in the merge API payload.
* Add scheduled cleanup for old index.db ImageStream cache tags.

## 10.0.0

First release of containerized IIB, cut from `main`. Tagged `ocp-v10.0.0`.

Releases up to and including 9.5.x are cut from `master` (legacy IIB) and tagged `v*`. The two
tracks now release independently from the same repository:

| | legacy (`master`) | containerized (`main`) |
| --- | --- | --- |
| git tag | `v9.5.4` | `ocp-v10.0.0` |
| built by | `build.yml` | `release_on_ocp_tag.yml` |
| image tags | `iib-*:v9.5.4`, `iib-*:latest`, `iib-api:qe` | `iib-api:ocp-v10.0.0`, `iib-worker:ocp-v10.0.0` |
| moving channel | `latest` | `ocp-latest` (main HEAD, via `build_on_main.yml`) |
| deployed to | production, by promoting a digest to the `prod` tag on Quay | QE and Stage |

The `ocp-` prefix keeps the containerized series out of the `v*` namespace that the legacy
release automation scans, so a release from `main` cannot reach the `latest` channel that
production is promoted from. At cutover the prefix is dropped and the series continues as `v*`.

* Containerized build architecture: workers fetch `index.db` from Quay via ORAS, mutate FBC
  config, push to git, and let Konflux build the final index image.

## 9.5.4

* Update dependency cryptography to v48 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1352
* chore: add agents repo to allowed_remote_resources by @ggallen in https://github.com/release-engineering/iib/pull/1360
* Update dependency setuptools to v83 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1364
* Update dependency cryptography to v50 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1371
* Fix push_configs_to_git to support simultaneous add and remove by @lipoja in https://github.com/release-engineering/iib/pull/1365
* Pass deprecated operator packages as rm_operators in handle_add_request by @lipoja in https://github.com/release-engineering/iib/pull/1367
* skip converting empty yaml objects by @ashwgit in https://github.com/release-engineering/iib/pull/1372
* Add SECURITY.md for CRA by @nmars in https://github.com/release-engineering/iib/pull/1376
* Add Hadolint for Dockerfiles and fix the errors by @chandwanitulsi in https://github.com/release-engineering/iib/pull/1374
* Scope overwrite_from_index_token to same-namespace images without path-scoped Docker auth by @chandwanitulsi in https://github.com/release-engineering/iib/pull/1370

## 9.5.3

* Update dependency wcwidth to v0.8.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1333
* Refactor set_registry_token to support repository-specific auth by @chandwanitulsi in https://github.com/release-engineering/iib/pull/1343

## 9.5.2

* Update dependency urllib3 to v2.7.0 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1324
* Update dependency mako to v1.3.12 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1323
* Update dependency python-qpid-proton to v0.40.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1318
* Update python Docker tag to v3.14.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1271
* Update dependency coverage to v7.14.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1326
* Update dependency googleapis-common-protos to v1.75.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1327
* Update dependency requests to v2.34.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1329
* Update dependency idna to v3.15 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1328

## 9.5.1

* Check for user in iib_no_ocp_label_allow_list by @MichalZelenak in https://github.com/release-engineering/iib/pull/1304
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/1314
* CLOUDDST-32368 : Fix FBC remove by only passing  DB-backed packages to opm registry rm by @ashwgit in https://github.com/release-engineering/iib/pull/1312

## 9.5.0

* chore(deps): update dependency google-auth to v2.43.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1229
* chore(deps): update dependency coverage to v7.11.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1230
* chore(deps): update dependency alembic to v1.17.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1223
* chore(deps): update dependency certifi to v2025.11.12 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1231
* chore(deps): update dependency googleapis-common-protos to v1.72.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1232
* chore(deps): update dependency cachetools to v6.2.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1234
* chore(deps): update dependency alembic to v1.17.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1237
* chore(deps): update dependency billiard to v4.2.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1238
* chore(deps): update dependency click to v8.3.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1239
* chore(deps): update dependency grpcio to v1.76.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1233
* chore(deps): update dependency botocore to v1.40.75 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1227
* chore(deps): update dependency boto3 to v1.40.75 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1224
* chore(deps): update dependency protobuf to v6.33.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1240
* chore(deps): update dependency iniconfig to v2.3.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1243
* chore(deps): update dependency coverage to v7.12.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1242
* chore(deps): update dependency pytest to v9 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1251
* chore(deps): update rabbitmq docker tag to v4.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1250
* chore(deps): update postgres docker tag to v18.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1249
* chore(deps): update dependency botocore to v1.40.76 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1248
* chore(deps): update dependency boto3 to v1.40.76 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1247
* chore(deps): update actions/checkout action to v6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1256
* chore(deps): update dependency stevedore to v5.6.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1255
* Avoid race condition on unit-tests by @JAVGan in https://github.com/release-engineering/iib/pull/1277
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/1282
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/1286
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/1287
* Unlock files when any Exception is raised. by @lipoja in https://github.com/release-engineering/iib/pull/1288
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/1292

## 9.4.3

* chore(deps): update dependency click to v8.3.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1168
* chore(deps): update dependency billiard to v4.2.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1171
* chore(deps): update dependency botocore to v1.40.35 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1170
* chore(deps): update dependency coverage to v7.10.7 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1172
* chore(deps): update dependency boto3 to v1.40.35 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1169
* chore(deps): update dependency wcwidth to v0.2.14 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1174
* merge-index: filter out pure fbc operators by @JAVGan in https://github.com/release-engineering/iib/pull/1175
* chore(deps): update dependency botocore to v1.40.39 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1177
* chore(deps): update dependency boto3 to v1.40.39 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1176
* chore(deps): update dependency grpcio to v1.75.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1183
* chore(deps): update postgres docker tag to v18 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1182
* chore(deps): update dependency botocore to v1.40.40 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1184
* chore(deps): update dependency boto3 to v1.40.40 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1185
* suggestion: add black-format to tox by @JAVGan in https://github.com/release-engineering/iib/pull/1179
* chore(deps): update dependency markupsafe to v3.0.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1186
* chore(deps): update dependency botocore to v1.40.41 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1188
* chore(deps): update dependency boto3 to v1.40.41 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1187
* merge_index_image: latest bundles for deprecation by @JAVGan in https://github.com/release-engineering/iib/pull/1180
* Adding helper functions for index.db caching by @lipoja in https://github.com/release-engineering/iib/pull/1162
* iib: bump dependencies by @JAVGan in https://github.com/release-engineering/iib/pull/1189
* chore(deps): update dependency botocore to v1.40.42 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1191
* chore(deps): update dependency boto3 to v1.40.42 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1190
* chore(deps): update dependency cryptography to v46.0.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1192
* chore(deps): update dependency botocore to v1.40.44 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1194
* Add konflux_utils module to monitor Konflux Pipelineruns by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/1181
* chore(deps): update python docker tag to v3.14.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1198
* chore(deps): update dependency certifi to v2025.10.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1197
* chore(deps): update dependency websocket-client to v1.9.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1200
* chore(deps): update dependency botocore to v1.40.48 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1196
* chore(deps): update dependency gssapi to v1.10.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1195
* chore(deps): update dependency boto3 to v1.40.48 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1193
* chore(deps): update dependency botocore to v1.40.49 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1202
* chore(deps): update dependency boto3 to v1.40.49 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1201
* chore(deps): update dependency sqlalchemy to v2.0.44 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1204
* chore(deps): update dependency alembic to v1.17.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1207
* chore(deps): update dependency cachetools to v6.2.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1208
* chore(deps): update dependency idna to v3.11 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1210
* chore(deps): update dependency botocore to v1.40.51 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1206
* chore(deps): update dependency boto3 to v1.40.51 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1205
* chore(deps): update dependency psycopg2-binary to v2.9.11 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1203
* chore(deps): update dependency charset-normalizer to v3.4.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1211
* chore(deps): update dependency cryptography to v46.0.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1216
* chore(deps): update dependency protobuf to v6.33.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1215
* chore(deps): update dependency coverage to v7.11.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1214
* chore(deps): update dependency botocore to v1.40.54 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1213
* chore(deps): update dependency boto3 to v1.40.54 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1212
* Adding .dockerignore file by @lipoja in https://github.com/release-engineering/iib/pull/1217

## 9.4.2

* bugfix: Avoid failing on git with no changes by @JAVGan in https://github.com/release-engineering/iib/pull/1165
* chore(deps): update dependency pytest to v8.4.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1141
* chore(deps): update actions/setup-python action to v6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1138
* chore(deps): update dependency pytest-cov to v6.3.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1142
* chore(deps): update dependency botocore to v1.40.25 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1133
* chore(deps): update dependency boto3 to v1.40.25 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1131
* chore(deps): update dependency pycparser to v2.23 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1147
* chore(deps): update dependency pytest-cov to v7 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1146
* chore(deps): update dependency cffi to v2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1145
* chore(deps): update dependency botocore to v1.40.27 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1144
* chore(deps): update dependency s3transfer to v0.14.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1148
* chore(deps): update dependency boto3 to v1.40.27 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1143
* chore(deps): update dependency botocore to v1.40.29 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1150
* chore(deps): update dependency botocore to v1.40.30 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1154
* chore(deps): update dependency boto3 to v1.40.30 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1149
* chore(deps): update dependency cryptography to v46 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1164
* chore(deps): update dependency grpcio to v1.75.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1163
* chore(deps): update dependency botocore to v1.40.33 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1161
* chore(deps): update dependency boto3 to v1.40.33 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1160

## 9.4.1

* Fix: Do not drop old columns for fbc-operations migration by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/1135

## 9.4.0

* chore(deps): update dependency botocore to v1.40.18 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1115
* chore(deps): update dependency coverage to v7.10.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1116
* chore(deps): update dependency botocore to v1.40.19 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1121
* chore(deps): update dependency boto3 to v1.40.19 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1114
* chore(deps): update dependency stevedore to v5.5.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1117
* chore(deps): update dependency typing-extensions to v4.15.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1118
* chore(deps): update dependency prompt-toolkit to v3.0.52 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1122
* chore(deps): update dependency alembic to v1.16.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1120
* Add support for multiple FBC fragments in fbc-operations endpoint by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/1119
* fix(CLOUDDST-29225): remove check for non-empty configs dir by @nmars in https://github.com/release-engineering/iib/pull/1123
* chore(deps): update dependency coverage to v7.10.6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1127
* chore(deps): update dependency botocore to v1.40.21 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1125
* chore(deps): update dependency boto3 to v1.40.21 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1124
* chore(deps): update dependency krb5 to v0.8.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1129
* chore(deps): update dependency cryptography to v45.0.7 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1128
* git_utils: Fix behavior for RM request by @JAVGan in https://github.com/release-engineering/iib/pull/1126
* chore(deps): update dependency gssapi to v1.10.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1130
* chore(deps): update dependency pyspnego to v0.12.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1132

## 9.3.3

* chore(deps): update dependency botocore to v1.40.14 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1108
* chore(deps): update dependency boto3 to v1.40.14 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1110
* Fix bug on failed_request_callback by @JAVGan in https://github.com/release-engineering/iib/pull/1112
* chore(deps): update dependency pbr to v7.0.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1111

## 9.3.2

* CLOUDDST-28116: IIB skip processing of task in final state by @ashwgit in https://github.com/release-engineering/iib/pull/1061
* Add functions to create and close gitlab MRs by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/1097
* chore(deps): update dependency sqlalchemy to v2.0.43 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1094
* chore(deps): update dependency pbr to v7 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1099
* chore(deps): update dependency wrapt to v1.17.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1098
* chore(deps): update dependency coverage to v7.10.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1101
* chore(deps): update python docker tag to v3.13.7 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1102
* Add oras_utils.py module to push and pull artifacts by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/1100
* chore(deps): update dependency requests to v2.32.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1103
* chore(deps): update postgres docker tag to v17.6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1104
* chore(deps): update dependency flask to v3.1.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1106
* fix(git_utils): get_git_token format adjustment by @JAVGan in https://github.com/release-engineering/iib/pull/1107

## 9.3.1

* chore(deps): update dependency botocore to v1.39.16 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1063
* chore(deps): update dependency s3transfer to v0.13.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1064
* chore(deps): update dependency sqlalchemy to v2.0.42 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1069
* chore(deps): update dependency grpcio to v1.74.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1071
* chore(deps): update dependency coverage to v7.10.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1066
* chore(deps): update dependency certifi to v2025.7.14 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1065
* chore(deps): update dependency botocore to v1.39.17 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1068
* chore(deps): update dependency boto3 to v1.39.17 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1062
* bugfix(workers): Only save to git FBC images by @JAVGan in https://github.com/release-engineering/iib/pull/1075
* Fix overwrite_from_index temp_dir bug by @xDaile in https://github.com/release-engineering/iib/pull/1070
* bugfix(git_utils): Use the git_url_map from params by @JAVGan in https://github.com/release-engineering/iib/pull/1078
* fix(git_utils): Do not fail when git repo url is not set by @JAVGan in https://github.com/release-engineering/iib/pull/1087
* chore(deps): update dependency certifi to v2025.8.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1086
* chore(deps): update dependency coverage to v7.10.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1085
* feat(utils): Sanitize logs of git operations by @JAVGan in https://github.com/release-engineering/iib/pull/1088
* chore(deps): update dependency cryptography to v45.0.6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1089
* chore(deps): update python docker tag to v3.13.6 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1091
* chore(deps): update dependency greenlet to v3.2.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1090
* chore(deps): update dependency charset-normalizer to v3.4.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1092
* chore(deps): update dependency coverage to v7.10.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1093

## 9.3.0

* Update dependency python-qpid-proton to v0.40.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1007
* Update python Docker tag to v3.13.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1004
* Update dependency greenlet to v3.2.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1008
* Update dependency grpcio to v1.73.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1010
* Update dependency zipp to v3.23.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1009
* Update dependency requests to v2.32.4 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1011
* Update dependency cryptography to v45.0.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1012
* Update dependency botocore to v1.38.34 by @renovate[bot] in https://github.com/release-engineering/iib/pull/986
* Update dependency boto3 to v1.38.34 by @renovate[bot] in https://github.com/release-engineering/iib/pull/985
* Update python Docker tag to v3.13.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1024
* Update dependency pytest-cov to v6.2.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1023
* Update dependency coverage to v7.9.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1022
* Update dependency botocore to v1.38.36 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1021
* Update dependency boto3 to v1.38.36 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1020
* Update dependency coverage to v7.9.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1025
* Update dependency botocore to v1.38.37 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1029
* Update dependency boto3 to v1.38.37 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1028
* Update dependency alembic to v1.16.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1027
* Update dependency certifi to v2025.6.15 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1026
* Update dependency pytest to v8.4.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1032
* Update dependency urllib3 to v2.5.0 [SECURITY] by @renovate[bot] in https://github.com/release-engineering/iib/pull/1033
* Update dependency botocore to v1.38.38 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1031
* Update dependency botocore to v1.38.39 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1035
* Update dependency boto3 to v1.38.39 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1030
* Update dependency pygments to v2.19.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1039
* Update dependency botocore to v1.38.41 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1038
* Update dependency boto3 to v1.38.41 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1037
* Add gitlab_tokens map for index_configs by @xDaile in https://github.com/release-engineering/iib/pull/1036
* Update dependency click-plugins to v1.1.1.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1042
* Update dependency botocore to v1.38.44 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1041
* Update dependency boto3 to v1.38.44 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1040
* Update dependency grpcio to v1.73.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1043
* Update dependency botocore to v1.39.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1045
* Update dependency boto3 to v1.39.0 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1044
* feat(CLOUDDST-23764): add utils for pushing to gitlab by @nmars in https://github.com/release-engineering/iib/pull/998
* chore(deps): update dependency cryptography to v45.0.5 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1048
* chore(deps): update dependency coverage to v7.9.2 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1049
* chore(deps): update dependency botocore to v1.39.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1047
* chore(deps): update dependency boto3 to v1.39.3 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1046
* Add git_commit usage by @xDaile in https://github.com/release-engineering/iib/pull/995
* chore(deps): update dependency typing-extensions to v4.14.1 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1054
* chore(deps): update dependency alembic to v1.16.4 by @renovate[bot] in https://github.com/release-engineering/iib/pull/1059

## New Contributors
* @nmars made their first contribution in https://github.com/release-engineering/iib/pull/998

## 9.2.5
*Update dependency setuptools to v78.1.1 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/969
* Update dependency sqlalchemy to v2.0.41 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/968
* Update dependency flask to v3.1.1 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/967
* Update dependency googleapis-common-protos to v1.70.0 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/966
* Update dependency mako to v1.3.10 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/965
* Update dependency typing-extensions to v4.13.2 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/959
* Update dependency celery to v5.5.2 by @renovate in https://github.com/release-engineering/iib/pull/971
* Update dependency kombu to v5.5.3 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/958
* Update dependency charset-normalizer to v3.4.2 by @renovate in https://github.com/release-engineering/iib/pull/972
* Update python Docker tag to v3.13.3 by @renovate in https://github.com/release-engineering/iib/pull/963
* Update dependency coverage to v7.8.1 by @renovate in https://github.com/release-engineering/iib/pull/973
* Update dependency cryptography to v44.0.3 by @renovate in https://github.com/release-engineering/iib/pull/974
* Update registry Docker tag to v3 by @renovate in https://github.com/release-engineering/iib/pull/961
* Update dependency prompt-toolkit to v3.0.51 by @renovate in https://github.com/release-engineering/iib/pull/975
* Update dependency botocore to v1.38.18 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/957
* Update dependency boto3 to v1.38.18 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/956
* Bump s3tranfer by @JAVGan in https://github.com/release-engineering/iib/pull/976
* Update dependency botocore to v1.38.20 by @renovate in https://github.com/release-engineering/iib/pull/953
* Update dependency boto3 to v1.38.20 by @renovate in https://github.com/release-engineering/iib/pull/952
* Update dependency certifi to v2025.4.26 by @renovate in https://github.com/release-engineering/iib/pull/977
* Update dependency click to v8.2.1 by @renovate in https://github.com/release-engineering/iib/pull/978
* Update dependency greenlet to v3.2.2 by @renovate in https://github.com/release-engineering/iib/pull/982
* Update rabbitmq Docker tag to v4.1 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/980
* Update postgres Docker tag to v17.5 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/979
* Add Index Catalog to GitLab push configuration by @JAVGan in https://github.com/release-engineering/iib/pull/970
* Update dependency alembic to v1.16.1 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/993
* Update dependency coverage to v7.8.2 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/992
* Update dependency botocore to v1.38.23 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/991
* Bump IIB's dependencies by @JAVGan in https://github.com/release-engineering/iib/pull/999

## 9.2.4

* Deprecate fbc bundles in chunks by @xDaile in https://github.com/release-engineering/iib/pull/938
* Updating requirements by @lipoja in https://github.com/release-engineering/iib/pull/960

## 9.2.3

* Fix memory leak in opm_render
* Update Dependencies

## 9.2.2

* Skip building multi-arch binary-less image
* Isolate temporary folders being used to fetch bundles form source and target index.
* Delay retries on podman_pull
* Add buildah retries on 403
* Merge index image failing with FBC operator present
* Update Dependencies

## 9.2.1

* Allow binaryless images to have the hidden DB
* Bump dependencies

## 9.2.0

* IIB uses opm render
* Add support for building binaryless catalogs
* Bump dependencies

## 9.1.1

* Add "--migrate-level" for opm_migrate if opm>1.46 by @JAVGan in https://github.com/release-engineering/iib/pull/795
* Update dependencies of IIB

## 9.1.0

* Converting timestamp object to string
* Force empty entrypoint to podman craete
* Allow "binary_image" to receive "scratch"
* Bump IIB's dependencies

## 9.0.1

* Bump IIB's dependencies

## 9.0.0

* Drop support of Python 3.8 by @lipoja in https://github.com/release-engineering/iib/pull/736
* Fix Python3.12 dev_env by @xDaile in https://github.com/release-engineering/iib/pull/738

## 8.9.0
* Remove Operator deprecations during rm request, if present by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/731
* Move the config to worker section by @chandwanitulsi in https://github.com/release-engineering/iib/pull/733
* add-deprecation worker implementation by @chandwanitulsi in https://github.com/release-engineering/iib/pull/713
* Remove deprecation data in fbc-operations, if present by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/732
* Update dependency werkzeug to v3.0.6 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/734

# 8.8.2
* Fixing generate dockerfile by @lipoja in https://github.com/release-engineering/iib/pull/729

## 8.8.1
* Fix fetching s3 bucket data by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/727

## 8.8.0
* Update dependency zipp to v3.19.1 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/705
* Update rabbitmq Docker tag to v3.13 by @renovate in https://github.com/release-engineering/iib/pull/622
* Update dependency SQLAlchemy to v2.0.31 by @renovate in https://github.com/release-engineering/iib/pull/696
* Add add-deprecations API endpoint by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/707
* Release s3 resources in a timely manner by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/680
* Check deprecation_schema for valid JSON by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/712
* create-emty-index - remove FBC opted in operators. by @lipoja in https://github.com/release-engineering/iib/pull/711
* Update dependency cryptography to v43 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/714
* Remove OPM usage for Dockerfile creation by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/716
* Update dependency SQLAlchemy to v2.0.35 by @red-hat-konflux in https://github.com/release-engineering/iib/pull/715
* Update requirements by @lipoja in https://github.com/release-engineering/iib/pull/718
* Update dependency werkzeug to v3.0.4 by @renovate in https://github.com/release-engineering/iib/pull/719

## 8.7.9
* replace related images registry for stage bundles by @chandwanitulsi in https://github.com/release-engineering/iib/pull/693
* Update dependency certifi to v2024.7.4 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/704
* Update rm endpoint to remove fbc opted in operators by @chandwanitulsi in https://github.com/release-engineering/iib/pull/699

## 8.7.8
* Fix OTEL issues when dealing with unsupported objects by @JAVGan in https://github.com/release-engineering/iib/pull/698
* Fix opm registry serve command by @chandwanitulsi in https://github.com/release-engineering/iib/pull/700
* Fix bug in port locking by @xDaile in https://github.com/release-engineering/iib/pull/702

## 8.7.7
* Update dependency requests to v2.32.2 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/690
* Update dependency urllib3 to v1.26.19 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/692
* Fix OPM port locking mechanism bug by @xDaile in https://github.com/release-engineering/iib/pull/695

## 8.7.6
* Fix bug introduced by e1393a2 commit by @xDaile in https://github.com/release-engineering/iib/pull/689

## 8.7.5
* Fix buildah retry mechanism by @xDaile in https://github.com/release-engineering/iib/pull/681
* Allow non tagged index image in IIB_GRAPH_MODE_INDEX_ALLOW_LIST by @xDaile in https://github.com/release-engineering/iib/pull/661
* Add atomic port locking mechanism by @xDaile in https://github.com/release-engineering/iib/pull/669
* Update dependency click-didyoumean to v0.3.1 by @renovate in https://github.com/release-engineering/iib/pull/659
* Update dependency flask-migrate to v4.0.7 by @renovate in https://github.com/release-engineering/iib/pull/664
* Update dependency botocore to v1.34.123 by @renovate in https://github.com/release-engineering/iib/pull/679
* Add OPM v1.40.0 to dev env by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/673
* Update dependency sqlalchemy to v2.0.30 by @renovate in https://github.com/release-engineering/iib/pull/665

## 8.7.4
* verify_operators_exists returns only unique packages by @lipoja in https://github.com/release-engineering/iib/pull/685

## 8.7.3
* Downgrade of qpid-proton by @lipoja in https://github.com/release-engineering/iib/pull/683

## 8.7.2
* Fix bug on `fbc_utils.enforce_json_config_dir` by @JAVGan in https://github.com/release-engineering/iib/pull/675
* Update dependency cryptography to v42.0.7 by @renovate in https://github.com/release-engineering/iib/pull/674
* Update dependency flask to v3.0.3 by @renovate in https://github.com/release-engineering/iib/pull/663
* Use BlockingConnection class from proton.utils by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/676

## 8.7.1
* Update dependency botocore to v1.34.81 by @renovate in https://github.com/release-engineering/iib/pull/662
* Update dependency idna to v3.7 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/666
* Update dependency botocore to v1.34.85 by @renovate in https://github.com/release-engineering/iib/pull/667
* Update dependency boto3 to v1.34.85 by @renovate in https://github.com/release-engineering/iib/pull/657
* Adding support of multiple operators in one fragment by @lipoja in https://github.com/release-engineering/iib/pull/660
* Fix bug with FBC YAML Operators by @JAVGan in https://github.com/release-engineering/iib/pull/655
* Update dependency werkzeug to v3.0.3 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/671
* Update dependency jinja2 to v3.1.4 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/670

## 8.7.0
* Adding support for new ocp_version_ranges by @lipoja in https://github.com/release-engineering/iib/pull/653
* Fix comma bundle version validation by @xDaile in https://github.com/release-engineering/iib/pull/654
* Update python Docker tag to v3.12.2 by @renovate in https://github.com/release-engineering/iib/pull/620
* Use multiple OPM versions in IIB by @chandwanitulsi in https://github.com/release-engineering/iib/pull/637
* Update actions/setup-python action to v5 by @renovate in https://github.com/release-engineering/iib/pull/648
* Update dependency importlib-resources to v6.4.0 by @renovate in https://github.com/release-engineering/iib/pull/645
* Update dependency botocore to v1.34.79 by @renovate in https://github.com/release-engineering/iib/pull/658


## 8.6.0
* Fixing logging in tracing.py by @lipoja in https://github.com/release-engineering/iib/pull/628
* Update dependency cryptography to v42.0.4 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/630
* Adding attributes to span by @lipoja in https://github.com/release-engineering/iib/pull/631
* Update actions/checkout action to v4 by @renovate in https://github.com/release-engineering/iib/pull/626
* Update dependency botocore to v1.34.55 by @renovate in https://github.com/release-engineering/iib/pull/638
* Update dependency boto3 to v1.34.55 by @renovate in https://github.com/release-engineering/iib/pull/636
* Update dependency coverage to v7.4.3 by @renovate in https://github.com/release-engineering/iib/pull/639
* Update postgres Docker tag to v14.11 by @renovate in https://github.com/release-engineering/iib/pull/619
* Update redhat-actions/push-to-registry action to v2.7.1 by @renovate in https://github.com/release-engineering/iib/pull/623
* Update dependency botocore to v1.34.57 by @renovate in https://github.com/release-engineering/iib/pull/641
* Update dependency boto3 to v1.34.57 by @renovate in https://github.com/release-engineering/iib/pull/640
* Update dependency cryptography to v42.0.5 by @renovate in https://github.com/release-engineering/iib/pull/642
* Update dependency flask to v3.0.2 by @renovate in https://github.com/release-engineering/iib/pull/644
* Bump version of requirements by @lipoja in https://github.com/release-engineering/iib/pull/647
* Backup index.db to prevent opm bug consequence by @xDaile in https://github.com/release-engineering/iib/pull/635

## 8.5.3
* Update dependency botocore to v1.34.29 by @renovate in https://github.com/release-engineering/iib/pull/615
* Update dependency boto3 to v1.34.29 by @renovate in https://github.com/release-engineering/iib/pull/614
* Fixing Python3.8 compatibility by @lipoja in https://github.com/release-engineering/iib/pull/624

## 8.5.2
* Adding result_backend config by @lipoja in https://github.com/release-engineering/iib/pull/610
* Update dependency jinja2 to v3.1.3 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/609
* Update dependency backoff to v1.11.1 by @renovate in https://github.com/release-engineering/iib/pull/608
* Update dependency alembic to v1.13.1 by @renovate in https://github.com/release-engineering/iib/pull/606
* Update dependency amqp to v5.2.0 by @renovate in https://github.com/release-engineering/iib/pull/607
* Update dependency MarkupSafe to v2.1.4 by @renovate in https://github.com/release-engineering/iib/pull/612
* Update dependency wcwidth to v0.2.13 by @renovate in https://github.com/release-engineering/iib/pull/613
* Batch update of requirements, Changed version of Python for GitHub Actions. by @lipoja in https://github.com/release-engineering/iib/pull/617

## 8.5.1
* Check if source_from_index is in iib_no_ocp_label_allow_list by @lipoja in https://github.com/release-engineering/iib/pull/599
* Use container-tool podman for _opm_index_add commands by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/600
* Fixing logging for allow_no_ocp_version by @lipoja in https://github.com/release-engineering/iib/pull/601
* Update dependency tomli to v1.2.3 by @renovate in https://github.com/release-engineering/iib/pull/585
* Update dependency flask-login to v0.6.3 by @renovate in https://github.com/release-engineering/iib/pull/584
* Update dependency wcwidth to v0.2.12 by @renovate in https://github.com/release-engineering/iib/pull/586
* Update dependency cryptography to v41.0.7 by @renovate in https://github.com/release-engineering/iib/pull/602
* Update dependency prompt-toolkit to v3.0.43 by @renovate in https://github.com/release-engineering/iib/pull/603
* Update dependency Mako to v1.3.0 by @renovate in https://github.com/release-engineering/iib/pull/604

## 8.5.0
* Add guardrails for UniqueViolation caused by parallel requests by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/592
* Adding parameter ignore_bundle_ocp_version to merge-index API by @lipoja in https://github.com/release-engineering/iib/pull/593
* Update dependency cryptography to v41.0.6 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/595

## 8.4.4
* Fixing github actions by @lipoja in https://github.com/release-engineering/iib/pull/590
* Adding config variable to allow adding bundles without ocp version label by @lipoja in https://github.com/release-engineering/iib/pull/589
* Allow skopeo inspect to check for images for any arch @chandwanitulsi in https://github.com/release-engineering/iib/pull/588

## 8.4.3
* Update dependency gssapi to v1.8.3 by @renovate in https://github.com/release-engineering/iib/pull/583
* Update dependency cryptography to v41.0.5 by @renovate in https://github.com/release-engineering/iib/pull/582
* Update dependency urllib3 to v1.26.18 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/580
* urllib3 is solo package by @lipoja in https://github.com/release-engineering/iib/pull/579
* Adding graph update mode for merge index image API endpoint by @lipoja in https://github.com/release-engineering/iib/pull/578
* Upgrade OPM to v1.26.4 by @chandwanitulsi in https://github.com/release-engineering/iib/pull/577

## 8.4.2
* Update dependency flask-sqlalchemy to v3.1.1 by @renovate in https://github.com/release-engineering/iib/pull/541
* Update dependency markupsafe to v2.1.3 by @renovate in https://github.com/release-engineering/iib/pull/544
* Update dependency prompt-toolkit to v3.0.39 by @renovate in https://github.com/release-engineering/iib/pull/545
* Fixing IIB KeyError when updating request state by @lipoja in https://github.com/release-engineering/iib/pull/569
* Adding OpenTelemetry collector/exporter for dev-env by @lipoja in https://github.com/release-engineering/iib/pull/565
* Pinning werkzeug to allow generation of docs. by @lipoja in https://github.com/release-engineering/iib/pull/572
* Flush request to database  by @lipoja in https://github.com/release-engineering/iib/pull/566
* Use py3.9 for Renovate bot runs by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/574
* Update dependency cryptography to v41.0.4 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/570
* Update dependency urllib3 to v1.26.17 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/571
* Upgrade opentelemetry-instrumentation to 0.41b0 by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/575

## 8.4.1
- Fix normalization bug when return value is non-dict by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/563

## 8.4.0
- Enable celery task deduplication by @lipoja in https://github.com/release-engineering/iib/pull/558
- Remove Dependabot and Reconfigure Renovate bot by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/552
- Fix opentelemetry span type bug by @xDaile in https://github.com/release-engineering/iib/pull/557
- Update dependency sqlalchemy to v2.0.19 by @renovate in https://github.com/release-engineering/iib/pull/549
- Upgrade PostgreSQL development version by @xDaile in https://github.com/release-engineering/iib/pull/559
- Log a warning message when "architecture" label is missing under "Labels" by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/561
- Add related_images check in IIB by @chandwanitulsi in https://github.com/release-engineering/iib/pull/556
- Move get_bundle_metadata to utils by @chandwanitulsi in https://github.com/release-engineering/iib/pull/560
- Update dependency deprecated to v1.2.14 by @renovate in https://github.com/release-engineering/iib/pull/540
- Update dependency grpcio to v1.57.0 by @renovate in https://github.com/release-engineering/iib/pull/542
- Update dependency mako to v1.2.4 by @renovate in https://github.com/release-engineering/iib/pull/543

## 8.3.0
- Retry buildah if incorrect arch created by @chandwanitulsi in https://github.com/release-engineering/iib/pull/529
- Update Grpcio and Protobuf versions by @xDaile in https://github.com/release-engineering/iib/pull/533
- Upgrade OPM to 1.28.0 by @chandwanitulsi in https://github.com/release-engineering/iib/pull/530
- Retry update_request with back-off factor  on failure by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/531
- Revert "Upgrade OPM to 1.28.0" by @chandwanitulsi in https://github.com/release-engineering/iib/pull/534
- Update Sphinx documentation by @xDaile in https://github.com/release-engineering/iib/pull/532
- Configure Renovate by @renovate in https://github.com/release-engineering/iib/pull/535
- Update dependency cryptography to v41 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/538
- Update dependency requests to v2.31.0 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/536
- Update dependency certifi to v2023 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/537
- Fix bugs in models post flask-sqlalchemy 3.0 and SQLAlchemy 2.0 migration by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/550
- Add support for "graph_update_mode" parameter in Add request by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/551
- Update dependency cryptography to v41.0.3 [SECURITY] by @renovate in https://github.com/release-engineering/iib/pull/553

## 8.2.0
- Adding from_index_startswith builds search filter by @lipoja in https://github.com/release-engineering/iib/pull/526
- Convert IIB_OTEL_TRACING to an env variable by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/527

## 8.1.1
- Add init file to iib/common module by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/524

## 8.1.0
- Adding missing 's' in fbc-operations endpoint documentation by @lipoja in https://github.com/release-engineering/iib/pull/519
- Adding IIB Instrumentation by @raks-tt in https://github.com/release-engineering/iib/pull/508
- Add Config variable which controls OpenTelemetry tracing by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/522
- Fixing deprecation of operator in FBC image by @lipoja in https://github.com/release-engineering/iib/pull/520

## 8.0.0
- Add logs for time tracking by @xDaile in https://github.com/release-engineering/iib/pull/507
- Bump sphinx from 5.3.0 to 6.1.3 by @dependabot in https://github.com/release-engineering/iib/pull/483
- Add token overwrite in build.py by @xDaile in https://github.com/release-engineering/iib/pull/510
- Bump sphinx from 6.1.3 to 6.2.0 by @dependabot in https://github.com/release-engineering/iib/pull/511
- Adding image filtering for fbc_operations requests by @lipoja in https://github.com/release-engineering/iib/pull/514
- Changing loading of user queue to accept new structure by @lipoja in https://github.com/release-engineering/iib/pull/509
- Adding filtering builds based on `from_index` by @lipoja in https://github.com/release-engineering/iib/pull/513
- Upgrade flask to 2.2.5 by @yashvardhannanavati in https://github.com/release-engineering/iib/pull/516

## 7.1.1
- Fix RM API endpoint - remove operator from FBC 
- Move cleanup function to the end of the request
- Fixing Bandid test

## 7.1.0
- Update dependabot.yml
- Bump actions/checkout from 2 to 3
- Add request id to prefix of iib temporary file
- Upgrade deps : sqlalchemy 2.0.0 major migration and others

## 7.0.1
- Fix fbc-operations bug where the requests failed when binary_image is not submitted

## 7.0.0
- Fix flake8 and mypy bugs
- Tweak Add and Rm worker logic to support the new fbc-operations endpoint
- Add new fbc-operations API endpoint

## 6.8.4
- Generate catalog cache right after opm migrate

## 6.8.3
- Fixed setting GID 0 for cache directory

## 6.8.2
- Fix user permissions on the generated cache

## 6.8.1
- Fix context issues for copying cache into the Dockerfile for FBC builds

## 6.8.0
- Add static types to IIB
- Upgrade dependencies to apply security fixes
- Increase default grpc wait time, retry delay and retry jitter
- Enable weekly rebuild of IIB images to patch old images regularly
- Use UBI8 for messaging
- Replace Travis CI with Github actions
- Build index image cache locally to enable multi-arch builds on amd64 machines
- Improved logging in the API response
- Unsupported retry package replaced by tenacity

## 6.7.2
- Fix bundle_replacements bug when the user doesn't provide it in regenerate-bundle requests

## 6.7.1
- Fix dev env compose files
- Fix bundle_replacements bug in regenerate-bundle request
- Upgrade OPM to 1.26.2 in dev env
- Fix buildah bud command retries
- Adding retry and port check when opm serve/opm registry serve is called

## 6.7.0
- Add bundle_replacements parameter to regenerate_bundle API and worker
- Bump mako version
- Increase iib_api_timeout to 120 seconds
- Fix RM request private registry bug

## 6.6.1
- Add recursive-related-bundles endpoint 
- Adding ability to create single-active-consumer queues
- Add static types and mypy checks
- Append overwrite index token to current docker config.

## 6.5.0
- Print version of binary files in log files
- Improve traceability in _get_present_bundles and fix tests
- Increase iib_api_timeout, iib_retry_delay and iib_retry_jitter
- Keep Gating feature in IIB and improve gating logging
- Adding fallback from SIGTERM to SIGKILL
- Fix dependency issues for python 3.9

## 6.4.0
- Add internal_index_image_copy and internal_index_image_copy_resolved to Add and Rm response
- Add a warning for when gating is disabled

## 6.3.0
- Fix create-empty-index endpoint to not accept build_tags
- Update black to stable version 22.3.0
- Build container image for message broker and push to quay.io
- Upgrade OPM to 1.21.0
- Remove FIXME comments for issues caught by bandit
- Bump pytest from 7.1.0 to 7.1.2 

## 6.2.0
- Fix bug of missing related_bundles param and logs param in API response
- Modify permissions on logs files 

## 6.1.0 
- Add support for Python3.9
- Enable send events to the broker
- Bump pytest from 6.2.5 to 7.0.0
- Use terminate function to shut down a process instead of kill
- Pretty print (log) of RequestConfig classes
- Logging improvements

## 6.0.2
- Added support for File-Based Catalog
- Dropped support for Python3.6
- Fixed bug for failing opm index deprecatetruncate
- Fixed loosing olm.maxOpenShiftVersion property
- Fixed bug for Buildah retries on 5XX
- Added Static Application Security Testing
- Updated Celery to 5.2.2 for Python 3.8
- Fixed mod_wsgi package in iib-api

## 5.0.0
 - Fix issue of deprecation list with duplicated bundles
 - Add mod_wsgi dependency to Dockerfile-api
 - Update opm in dev env to v1.19.5
 - Add framework to support FBC indexes
 - Upgrade Flask 2.0.2, Werkzeug 2.0.2, Celery 5.1.2, Kombu 5.1.0
 - Add support for Python 3.8
 - Add retries and minor fixes for buildah commands
 - Add REGISTRY_AUTH_FILE support in dev env
 - Add support for AWS S3 buckets for artifacts storage
 - Add github action to build API image on tag push

## 4.9.0
 - Fix the comparison of index image and bundle
 - Avoid failing to create-empty-index when labels are not set
 - Generate registry certificates automatically for dev env
 - Remove x509ignoreCN workaround
 - Update OPM, grpcurl and operator-sdk in dev-env

## 4.8.0
- pinning is now a customization. If customization is used for an organization, it will not be
  done automatically unless explicitly specified
- renamed Declarative Config to File Based Config
- added support for filtering on user, request_type and index_image on builds endpoint

## 4.7.0
- having relatedImages and RELATED_IMAGES_* in the bundle image is now valid for regeneration
- fixed inconsistencies in arch selection code for different endpoints

## 4.6.2
- Attempt adding maxOpenshiftVersion property only when adding bundles to index

## 4.6.1
- fixed bug to use registry token while inspecting image

## 4.6.0
- added build and push iib-worker and iib-api images to quay.io
- fixed bug to clean local manifest lists before creating a new one
- used ubi8 as base images for api and worker
- fixed merge-index-image bug that created the same manifest list twice
- added setting OcpMaxVersion property in merge-index-image
- added new attribute 'build_tags' for index_image operations
- bumped pytest-cov from 2.12.1 to 3.0.0
- bumped coverage from 5.5 to 6.0.1

## 4.5.0
- replaced manifest-tool with buildah to build manifest lists
- added declarative config migrator to worker dockerfile

## 4.4.1
- fixed merge-index-image bugs
- fixed deprecatetruncate command

## 4.4.0
- deprecated legacy support for OMPS

## 4.3.0
- fixed memcached key length error
- fixed registry_auth in batch regenerate-bundle requests
- added related_bundles api endpoint for regenerate-bundle requests

## 4.2.0
- Add create-empty-index functionality
- Replace custom retry with retry package and setting backoff interval for skopeo_inspect
- Set --arch when building images
- Bump pytest-cov from 2.12.0 to 2.12.1
- Remove retry delay during tests
- Request and urllib3 update
- Use pinned runtime requirements in tests
- Fix apply_repo_enclosure bug when namespace is None

## 4.1.0
- removed support for privileged users
- added retries for OMPS pushes
- fixed bug in merge-index-image endpoint to deprecate invalid bundles instead of filtering them
- added functionality to add olm.maxOpenShiftVersion property to bundles being added

## 4.0.0
- fixed use of token when inspecting source and target indexes in merge-index-image endpoint
- added support for substitutes-for functionality supported in OPM 1.17.0
- upgraded py from 1.9.0 to 1.10.0
- changed format of iib_organization_customizations to make it more generic
- fixed bug to re-add labels to indexes if deprecation is run in add requests
- upgraded pytest from 6.2.3 to 6.2.4
- fixed a bug where a variable isn't assigned in handle_add_request
- fixed bug to preserve double quotes when parsing YAML files in regenerate-bundle
- added support for image_name_from_labels and enclose_repo customizations in regenerate-bundle

## 3.11.2
- fixed bug to filter unique bundles from listBundles response
- added support for private registry pull secrets to regenerate bundle requests
- added podman container-tool when merging indexes
- upgraded pytest from 6.2.2 to 6.2.3
- upgraded opm in dev environment to v1.16.1
- fixed skopeo pull to retry when mediatype is none
- fixed index_image_resolved bug for merge index image endpoint
- fixed ocp_version range filter
- stopped setting content-encoding on AMQP messages

## 3.11.1
- fixed bugs for deprecating bundles in add requests
- upgraded cryptography from 3.3.1 to 3.3.2
- upgraded jinja2 from 2.11.1 to 2.11.3
- added new attribute index_image_resolved to add and rm response

## 3.11.0
- fixed docker-compose quirks
- added support for parsing bundle version in merge-index-image before adding it to the index
- added better error handling for regenerate-bundle requests
- added support for deprecation list in add requests

## 3.10.1
- fix distribution_scope bug

## 3.10.0
- added propagation of validated distribution_scope
- added ability to turn on caching for skopeo inspect of images with same digest
- updated API documentation

## 3.9.2
### Added
- Ignoring duplicate bundles in payload for add operator request
