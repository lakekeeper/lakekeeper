# Changelog

## [0.16.0](https://github.com/lakekeeper/lakekeeper/compare/v0.15.0...v0.16.0) (2027-01-02)


### ⚠ BREAKING CHANGES

* **authz:** createTable vends the storage credentials a load would give ([#2488](https://github.com/lakekeeper/lakekeeper/issues/2488))
* **storage:** keep trailing spaces in ADLS paths and refuse trailing dots ([#2456](https://github.com/lakekeeper/lakekeeper/issues/2456))
* **authz:** decide on names and paths as they are stored ([#2440](https://github.com/lakekeeper/lakekeeper/issues/2440))
* **tasks:** refuse postponing tasks of queues without a schedule endpoint ([#2445](https://github.com/lakekeeper/lakekeeper/issues/2445))
* **s3-signer:** sign only requests to the warehouse's storage endpoint ([#2427](https://github.com/lakekeeper/lakekeeper/issues/2427))
* **tasks:** the queue config GET shows the effective config ([#2413](https://github.com/lakekeeper/lakekeeper/issues/2413))
* **tasks:** each task attempt carries the time of its last heartbeat
* **tasks:** a picked task carries its heartbeat timeout
* **s3:** same object tagging rules for vended credentials and remote signing ([#2390](https://github.com/lakekeeper/lakekeeper/issues/2390))
* **openfga:** openfga-client 0.7, http token endpoints need opt-in ([#2383](https://github.com/lakekeeper/lakekeeper/issues/2383))
* **authz:** authorizers can decide on governance tags; requests resolve, decide and record in rounds ([#2356](https://github.com/lakekeeper/lakekeeper/issues/2356))
* **authn:** limes 0.8 with an authentication cache ([#2350](https://github.com/lakekeeper/lakekeeper/issues/2350))
* **catalog:** validate manifest list and statistics file locations ([#2273](https://github.com/lakekeeper/lakekeeper/issues/2273))
* **views:** register a view from an existing metadata file ([#2336](https://github.com/lakekeeper/lakekeeper/issues/2336))
* **authn:** identify trusted engines by token claims ([#2266](https://github.com/lakekeeper/lakekeeper/issues/2266))
* **io:** object versions, version listing and tags in storage ([#2162](https://github.com/lakekeeper/lakekeeper/issues/2162))

### Features

* **adls:** carry listing ETags and pin range reads to them ([#2340](https://github.com/lakekeeper/lakekeeper/issues/2340)) ([4e05f79](https://github.com/lakekeeper/lakekeeper/commit/4e05f79682b11ab04ec2ec5fc75814a98858d850))
* **api:** grants and tags APIs are stable ([#2358](https://github.com/lakekeeper/lakekeeper/issues/2358)) ([9d9b677](https://github.com/lakekeeper/lakekeeper/commit/9d9b6778454733f5191b518107c04fecc554d0c9))
* **audit:** hand audit records to a list of sinks, with the log as the first ([#2296](https://github.com/lakekeeper/lakekeeper/issues/2296)) ([1141d28](https://github.com/lakekeeper/lakekeeper/commit/1141d285c71a0c8b3807067c75bdaec610d24f80))
* **audit:** record each response that hands out vended storage credentials ([#2470](https://github.com/lakekeeper/lakekeeper/issues/2470)) ([730628a](https://github.com/lakekeeper/lakekeeper/commit/730628a2bfb2b60af62996b8c862b5b0b37ccc10))
* **authn:** answer 503 when the identity provider cannot be reached ([#2332](https://github.com/lakekeeper/lakekeeper/issues/2332)) ([efcecae](https://github.com/lakekeeper/lakekeeper/commit/efcecaef2c9e83e6bc4a61b54bb1590087186870))
* **authn:** identify trusted engines by token claims ([#2266](https://github.com/lakekeeper/lakekeeper/issues/2266)) ([b012142](https://github.com/lakekeeper/lakekeeper/commit/b012142eaccdb1d61d78d6b5b2cee3eb69eb897e))
* **authn:** limes 0.8 with an authentication cache ([#2350](https://github.com/lakekeeper/lakekeeper/issues/2350)) ([e105846](https://github.com/lakekeeper/lakekeeper/commit/e105846bc3016f1c5aa7177fb29024304684d452))
* **authz:** authorizers can decide on governance tags; requests resolve, decide and record in rounds ([#2356](https://github.com/lakekeeper/lakekeeper/issues/2356)) ([0b35b1f](https://github.com/lakekeeper/lakekeeper/commit/0b35b1f37e0975f4c18048cb59b574b6d7175ae5))
* **authz:** build a subtree grant scope from one resource type ([#2504](https://github.com/lakekeeper/lakekeeper/issues/2504)) ([0decc27](https://github.com/lakekeeper/lakekeeper/commit/0decc27250f7967a01a3c97830ef133b473586f2))
* **authz:** decide each table's own action in one batch call ([#2378](https://github.com/lakekeeper/lakekeeper/issues/2378)) ([29b4493](https://github.com/lakekeeper/lakekeeper/commit/29b4493ad396e06022b9bdde20dda1f2d9807409))
* **catalog:** expose tags as IRC labels ([#2200](https://github.com/lakekeeper/lakekeeper/issues/2200)) ([e9b202d](https://github.com/lakekeeper/lakekeeper/commit/e9b202d1f04c579fdcdc2749ac1fe74b0ab8ca41))
* **catalog:** refuse snapshots that break the table history ([19a9a6d](https://github.com/lakekeeper/lakekeeper/commit/19a9a6d405cf82618899dd95ee52d39be681181a))
* **catalog:** store commit times in order and not ahead of the server clock ([19a9a6d](https://github.com/lakekeeper/lakekeeper/commit/19a9a6d405cf82618899dd95ee52d39be681181a))
* export `define_id_type!` for id types in other crates ([#2385](https://github.com/lakekeeper/lakekeeper/issues/2385)) ([bc1f3c9](https://github.com/lakekeeper/lakekeeper/commit/bc1f3c98d2349508b92f7492c2deab4f730acf8b))
* folder containment on Location, and the migration status of an extension ([#2316](https://github.com/lakekeeper/lakekeeper/issues/2316)) ([504467a](https://github.com/lakekeeper/lakekeeper/commit/504467a26282e330552902ef9e091f5cff83140a))
* **grants:** find the projects, warehouses and namespaces with a grant below them ([#2275](https://github.com/lakekeeper/lakekeeper/issues/2275)) ([179d7a7](https://github.com/lakekeeper/lakekeeper/commit/179d7a74face324d98c6645f5d1448be0ae0e8fa))
* **io:** object versions, version listing and tags in storage ([#2162](https://github.com/lakekeeper/lakekeeper/issues/2162)) ([d1c38de](https://github.com/lakekeeper/lakekeeper/commit/d1c38de96500205ecb39f00010ae32d332d65c8e))
* **io:** read small objects without a HEAD on S3 and ADLS ([#2116](https://github.com/lakekeeper/lakekeeper/issues/2116)) ([232695c](https://github.com/lakekeeper/lakekeeper/commit/232695c33bd8e2df79c7c56c213ff717b5b5b9c1))
* **management:** search finds the table that contains a storage path ([#2276](https://github.com/lakekeeper/lakekeeper/issues/2276)) ([40bc0c7](https://github.com/lakekeeper/lakekeeper/commit/40bc0c70e3475373f3f74f22d86b3f4eee36ab9a))
* **manifest:** let other crates build parse errors and set sizes as u64 ([#2489](https://github.com/lakekeeper/lakekeeper/issues/2489)) ([87d160c](https://github.com/lakekeeper/lakekeeper/commit/87d160c61b11ae6d30ecb61e2c967ffbc7674b15))
* **manifest:** let other crates edit manifest lists, manifests and Avro position delete files ([#2482](https://github.com/lakekeeper/lakekeeper/issues/2482)) ([5d73ab5](https://github.com/lakekeeper/lakekeeper/commit/5d73ab5625ff2b7853552a8c25d17df49bd0d209))
* **openfga:** authenticate to OpenFGA with a bearer token read from a file ([#2384](https://github.com/lakekeeper/lakekeeper/issues/2384)) ([7f05c60](https://github.com/lakekeeper/lakekeeper/commit/7f05c603e5bcb285bd2e8e38e62d06c384c15167))
* **postgres:** export DBErrorHandler, so downstream crates report database errors as the catalog does ([#2306](https://github.com/lakekeeper/lakekeeper/issues/2306)) ([7bfdb26](https://github.com/lakekeeper/lakekeeper/commit/7bfdb266969bb3ee2faf79e153dfed5a1d6f01c4))
* **projects:** `LAKEKEEPER__SINGLE_PROJECT` for servers with one project ([#2391](https://github.com/lakekeeper/lakekeeper/issues/2391)) ([bbe48b3](https://github.com/lakekeeper/lakekeeper/commit/bbe48b3544179d455e671f63abf6293cf396f269))
* **server:** read metadata files without a size limit, and make the metadata limit public ([#2410](https://github.com/lakekeeper/lakekeeper/issues/2410)) ([9fec39d](https://github.com/lakekeeper/lakekeeper/commit/9fec39d3a50b33f992c9fdf00cabc23b19819111))
* **storage:** close database connections after 30 minutes by default ([#2363](https://github.com/lakekeeper/lakekeeper/issues/2363)) ([6f65dd3](https://github.com/lakekeeper/lakekeeper/commit/6f65dd371ca550765682772c5cb241504ace0afc))
* **storage:** make the storage validation helpers public ([#2328](https://github.com/lakekeeper/lakekeeper/issues/2328)) ([45e1f96](https://github.com/lakekeeper/lakekeeper/commit/45e1f96dbf0731a48e6960662a19d4f4e3be9f20))
* **storage:** name the storage hosts when validation gets no answer ([#2392](https://github.com/lakekeeper/lakekeeper/issues/2392)) ([ca66cc9](https://github.com/lakekeeper/lakekeeper/commit/ca66cc944fa0aa69132c6688d935449e6d8e7954))
* table health for Iceberg tables ([#2435](https://github.com/lakekeeper/lakekeeper/issues/2435)) ([000dff1](https://github.com/lakekeeper/lakekeeper/commit/000dff199bc13ceee72b93b9a1fcf705880c5843))
* **table-health:** evaluate all tables of a warehouse on request ([#2492](https://github.com/lakekeeper/lakekeeper/issues/2492)) ([488e038](https://github.com/lakekeeper/lakekeeper/commit/488e038dd46da84e58a029d89005f447358e3ef1))
* **table-health:** judge tables by the warehouse's maintenance settings ([#2475](https://github.com/lakekeeper/lakekeeper/issues/2475)) ([3ef0c5e](https://github.com/lakekeeper/lakekeeper/commit/3ef0c5ecf57feebda1a2b999d6471ef620378104))
* **table-health:** severity grows with the size of the problem ([#2493](https://github.com/lakekeeper/lakekeeper/issues/2493)) ([2af765e](https://github.com/lakekeeper/lakekeeper/commit/2af765ea677c0acfd9d5f8adc7c044788efb98ab))
* **tables:** let extensions add to a new table before it is committed ([#2501](https://github.com/lakekeeper/lakekeeper/issues/2501)) ([249904b](https://github.com/lakekeeper/lakekeeper/commit/249904b618aa0336fa79b423aa956a3f5285121a))
* **tables:** replace schemas, specs and sort orders that keep their id ([#2376](https://github.com/lakekeeper/lakekeeper/issues/2376)) ([a669973](https://github.com/lakekeeper/lakekeeper/commit/a66997359b20e63b30be0155b65e8f742d0828f3))
* **tables:** store geometry and geography columns ([#2382](https://github.com/lakekeeper/lakekeeper/issues/2382)) ([e0bad92](https://github.com/lakekeeper/lakekeeper/commit/e0bad9223a9deca6b209bff028900d50f21b4bf6))
* **tasks:** a picked task carries its heartbeat timeout ([9b467c9](https://github.com/lakekeeper/lakekeeper/commit/9b467c97bfa5b7b28d014b454f76b42b14784ded))
* **tasks:** ask a task for its retry decision without recording a failure ([9b467c9](https://github.com/lakekeeper/lakekeeper/commit/9b467c97bfa5b7b28d014b454f76b42b14784ded))
* **tasks:** each task attempt carries the time of its last heartbeat ([9b467c9](https://github.com/lakekeeper/lakekeeper/commit/9b467c97bfa5b7b28d014b454f76b42b14784ded))
* **tasks:** read table health targets of queues a process does not register ([#2483](https://github.com/lakekeeper/lakekeeper/issues/2483)) ([95a88e3](https://github.com/lakekeeper/lakekeeper/commit/95a88e396bb83090d3744e865648b710f9c66c02))
* **tasks:** register a task queue without user configuration ([#2343](https://github.com/lakekeeper/lakekeeper/issues/2343)) ([93f4d3c](https://github.com/lakekeeper/lakekeeper/commit/93f4d3c7d4416b6f560dfb48d5995b8a893ecc95))
* **tasks:** tables show a running label while an opted-in task works on them ([#2476](https://github.com/lakekeeper/lakekeeper/issues/2476)) ([c951d2b](https://github.com/lakekeeper/lakekeeper/commit/c951d2b37bd46dce604d815dc095747ae98e6ff8))
* **tasks:** the queue config GET shows the effective config ([#2413](https://github.com/lakekeeper/lakekeeper/issues/2413)) ([174876b](https://github.com/lakekeeper/lakekeeper/commit/174876b3912cea1cf07f742adfc0e4c0229c3599))
* **ui:** console 0.35.0 with the S3 object tagging switch ([#2398](https://github.com/lakekeeper/lakekeeper/issues/2398)) ([8d799ba](https://github.com/lakekeeper/lakekeeper/commit/8d799ba3d0be008b1302c0866a4df3e24d773e7d))
* **ui:** console v0.30.0 ([#2305](https://github.com/lakekeeper/lakekeeper/issues/2305)) ([c41dce5](https://github.com/lakekeeper/lakekeeper/commit/c41dce51f706a98c380c8a4da18beec696332df9))
* **ui:** console v0.31.0 ([#2312](https://github.com/lakekeeper/lakekeeper/issues/2312)) ([af23bff](https://github.com/lakekeeper/lakekeeper/commit/af23bff31400804edf676d124dbb7ffaaa3b7011))
* **views:** register a view from an existing metadata file ([#2336](https://github.com/lakekeeper/lakekeeper/issues/2336)) ([d1cffa2](https://github.com/lakekeeper/lakekeeper/commit/d1cffa24c7de33ea757e0bd03329689408236f82))
* **warehouse:** change storage settings without sending the credential again ([#2444](https://github.com/lakekeeper/lakekeeper/issues/2444)) ([5f2861e](https://github.com/lakekeeper/lakekeeper/commit/5f2861e01b96fe05c22474ba1ed12b76818141a7))
* **warehouse:** owners of a managed warehouse can change its soft-deletion settings and format-version policy ([#2279](https://github.com/lakekeeper/lakekeeper/issues/2279)) ([c759d66](https://github.com/lakekeeper/lakekeeper/commit/c759d666324f3b8484a625978af1d782539ffff3))


### Bug Fixes

* **adls:** delete only the file a failed write created ([#2386](https://github.com/lakekeeper/lakekeeper/issues/2386)) ([a707a29](https://github.com/lakekeeper/lakekeeper/commit/a707a2908165acf64380282d9cd5bdf0bd4d5d82))
* an event reaches the listeners registered when it is dispatched ([#2325](https://github.com/lakekeeper/lakekeeper/issues/2325)) ([f217653](https://github.com/lakekeeper/lakekeeper/commit/f217653f0504302d2f213a9a5c967737f9987ee6))
* **api:** refuse unknown keys in a tabular id ([#2362](https://github.com/lakekeeper/lakekeeper/issues/2362)) ([e3edad7](https://github.com/lakekeeper/lakekeeper/commit/e3edad748dc958b333e84cb996317cf81d36569a))
* **audit:** a new action enum adds values to action_name, not a format change ([#2307](https://github.com/lakekeeper/lakekeeper/issues/2307)) ([3d5be6e](https://github.com/lakekeeper/lakekeeper/commit/3d5be6e513d8c1d868d702705bbacf2f4d0ec746))
* **authz:** createTable vends the storage credentials a load would give ([#2488](https://github.com/lakekeeper/lakekeeper/issues/2488)) ([a1dc1e6](https://github.com/lakekeeper/lakekeeper/commit/a1dc1e6399011a9b9196a5d16be7b46ad64744de))
* **authz:** decide on names and paths as they are stored ([#2440](https://github.com/lakekeeper/lakekeeper/issues/2440)) ([90f1db9](https://github.com/lakekeeper/lakekeeper/commit/90f1db927aff89413e4088c2e99a59cc1110b04f))
* Azure storage connections use rustls like all other outbound connections ([#2300](https://github.com/lakekeeper/lakekeeper/issues/2300)) ([be697b9](https://github.com/lakekeeper/lakekeeper/commit/be697b9b658f54427a3ca89f4fa0f3cd18e8f720))
* **catalog:** a dropped table keeps its location until its purge has finished ([#2270](https://github.com/lakekeeper/lakekeeper/issues/2270)) ([5d0ba8b](https://github.com/lakekeeper/lakekeeper/commit/5d0ba8b7bfe31c8a6e5b2fc94b15e33cf75e42bb))
* **catalog:** a filtered listing keeps reading until its page is full, also for generic tables ([#2304](https://github.com/lakekeeper/lakekeeper/issues/2304)) ([9fdf047](https://github.com/lakekeeper/lakekeeper/commit/9fdf04764350b503a78663206ba196b9a3d23408))
* **catalog:** an undrop fails while the expiration task is already deleting the table ([#2309](https://github.com/lakekeeper/lakekeeper/issues/2309)) ([1cf22eb](https://github.com/lakekeeper/lakekeeper/commit/1cf22eb5458dbe0c1d4dfd3510164de56e3eff9a))
* **catalog:** concurrent namespace property updates keep each other's changes ([#2283](https://github.com/lakekeeper/lakekeeper/issues/2283)) ([215080e](https://github.com/lakekeeper/lakekeeper/commit/215080e36050b30050dbcee79dd6ee5056d2432d))
* **catalog:** the next-page token of a filtered listing belongs to the last returned item ([#2278](https://github.com/lakekeeper/lakekeeper/issues/2278)) ([c18bc33](https://github.com/lakekeeper/lakekeeper/commit/c18bc33468d3574a517e476d3be70892e9c8304d))
* **catalog:** validate manifest list and statistics file locations ([#2273](https://github.com/lakekeeper/lakekeeper/issues/2273)) ([2ee5516](https://github.com/lakekeeper/lakekeeper/commit/2ee5516c00f8dc580203e72cdcf80e29074e60a8))
* **db:** a configured Postgres root certificate is the only one trusted ([#2352](https://github.com/lakekeeper/lakekeeper/issues/2352)) ([5c72cab](https://github.com/lakekeeper/lakekeeper/commit/5c72cab6638b30a67c740b9047e9c5ce5913fe7c))
* **deps:** pin the iceberg fork that writes manifests with the deflate codec ([#2263](https://github.com/lakekeeper/lakekeeper/issues/2263)) ([9a856f0](https://github.com/lakekeeper/lakekeeper/commit/9a856f0c25c60f8af352d5280fb5c9e5b12abd9c))
* **deps:** update kube to 5.2.0 (RUSTSEC-2026-0600) ([#2349](https://github.com/lakekeeper/lakekeeper/issues/2349)) ([fee1729](https://github.com/lakekeeper/lakekeeper/commit/fee1729be8b30f0c84b52c3a99bc3c4fbf256a46))
* **deps:** update parquet to 59.3.3 and url to 2.5.9 (RUSTSEC-2026-0595, RUSTSEC-2026-0592) ([#2341](https://github.com/lakekeeper/lakekeeper/issues/2341)) ([5765281](https://github.com/lakekeeper/lakekeeper/commit/576528167de96ab2e448ccfd30448a086a0f8f17))
* **deps:** update quinn-udp to 0.5.16 (RUSTSEC-2026-0538) ([#2299](https://github.com/lakekeeper/lakekeeper/issues/2299)) ([3b2c949](https://github.com/lakekeeper/lakekeeper/commit/3b2c949c218a118eae64010296571435d71cd475))
* **deps:** use async-nats 0.53 from crates.io ([#2373](https://github.com/lakekeeper/lakekeeper/issues/2373)) ([9eb6741](https://github.com/lakekeeper/lakekeeper/commit/9eb6741439806e9be3ef2bee5a7f607bb96cd700))
* **docker:** run the image as a non-root user ([#2412](https://github.com/lakekeeper/lakekeeper/issues/2412)) ([5ef3626](https://github.com/lakekeeper/lakekeeper/commit/5ef3626ae154b5ca56d5e1e7e88d52c7fcf1e0cf))
* **examples:** fall back to a Maven Central mirror for Spark packages ([#2360](https://github.com/lakekeeper/lakekeeper/issues/2360)) ([18a9ded](https://github.com/lakekeeper/lakekeeper/commit/18a9dedbb29d99c12a801871ff5de3bb13292604))
* **gcs:** writes to buckets with hierarchical namespace no longer fail on new folders ([#2289](https://github.com/lakekeeper/lakekeeper/issues/2289)) ([20075ae](https://github.com/lakekeeper/lakekeeper/commit/20075aefab7239ed48d0b6034560e5419171f282))
* **io:** read an S3 object into one buffer ([#2370](https://github.com/lakekeeper/lakekeeper/issues/2370)) ([acde68a](https://github.com/lakekeeper/lakekeeper/commit/acde68ab8f5024458ba1a38a505436caec4b4f20))
* **manifest:** limit memory, nesting and run time of decoding Avro files ([#2503](https://github.com/lakekeeper/lakekeeper/issues/2503)) ([17b13bd](https://github.com/lakekeeper/lakekeeper/commit/17b13bd82eb471c0d0320b051fab00ff628fc678))
* **manifest:** read manifest lists of up to 128 MiB in one block ([#2480](https://github.com/lakekeeper/lakekeeper/issues/2480)) ([687533b](https://github.com/lakekeeper/lakekeeper/commit/687533b4123b40a760ab4fae526845f0e5b6ed17))
* name the SQL page in docs and storage validation messages ([#2401](https://github.com/lakekeeper/lakekeeper/issues/2401)) ([2372e94](https://github.com/lakekeeper/lakekeeper/commit/2372e94fc1a38b58608eba3ac9aa4f2f5cabd500))
* **namespace:** recursive delete purges tables that were already dropped with purge ([#2339](https://github.com/lakekeeper/lakekeeper/issues/2339)) ([738b630](https://github.com/lakekeeper/lakekeeper/commit/738b630cae499a307a2023e0de80b67bebff5fdc))
* **namespace:** reject an empty namespace on create with 400 ([#2359](https://github.com/lakekeeper/lakekeeper/issues/2359)) ([235fef1](https://github.com/lakekeeper/lakekeeper/commit/235fef1ee5ef860ee154bfdd6c913f41aca9b36f))
* **namespaces:** build new namespace locations from stored ancestor names ([#2450](https://github.com/lakekeeper/lakekeeper/issues/2450)) ([53b4462](https://github.com/lakekeeper/lakekeeper/commit/53b4462cff363271488012312484b0a0d80af9ca))
* **openfga:** reconcile keeps tuples of deactivated warehouses ([#2481](https://github.com/lakekeeper/lakekeeper/issues/2481)) ([5526e8e](https://github.com/lakekeeper/lakekeeper/commit/5526e8e52f329a05fedc064d92931b42e4ba4ae0))
* return 204 No Content from transactions/commit ([#2434](https://github.com/lakekeeper/lakekeeper/issues/2434)) ([6d4de84](https://github.com/lakekeeper/lakekeeper/commit/6d4de84718a9ced13087dc067ba26cbe0799d84a))
* RUSTSECS-2026-549 -550 -559 and ignore -620 ([#2377](https://github.com/lakekeeper/lakekeeper/issues/2377)) ([660a69e](https://github.com/lakekeeper/lakekeeper/commit/660a69e9c99f2e19439aeb2f72e954c8a337e7b9))
* **s3-signer:** read object keys byte for byte ([#2348](https://github.com/lakekeeper/lakekeeper/issues/2348)) ([b31a79c](https://github.com/lakekeeper/lakekeeper/commit/b31a79c4aabdb17ce2b55f8aebf10d3e7d5211c5))
* **s3-signer:** sign only requests to the warehouse's storage endpoint ([#2427](https://github.com/lakekeeper/lakekeeper/issues/2427)) ([e35fa1e](https://github.com/lakekeeper/lakekeeper/commit/e35fa1e7f9cc92a237217b675ce32154ae81e04a))
* **s3:** abort the multipart upload of a dropped write ([#2369](https://github.com/lakekeeper/lakekeeper/issues/2369)) ([abd2e04](https://github.com/lakekeeper/lakekeeper/commit/abd2e048286a7d10f68e7e4921988296134fbf37))
* **s3:** same object tagging rules for vended credentials and remote signing ([#2390](https://github.com/lakekeeper/lakekeeper/issues/2390)) ([b2d8b42](https://github.com/lakekeeper/lakekeeper/commit/b2d8b423829be5e0b1b46343ff757ae4dd141865))
* **s3:** stop loading the system identity and assumed roles for every storage operation ([#2424](https://github.com/lakekeeper/lakekeeper/issues/2424)) ([74a8b98](https://github.com/lakekeeper/lakekeeper/commit/74a8b9829c39f5890bfe54ffbd2b8a8ae5d64ff4))
* **storage:** catch overlapping ADLS warehouses whose locations are spelled differently ([#2442](https://github.com/lakekeeper/lakekeeper/issues/2442)) ([12f407c](https://github.com/lakekeeper/lakekeeper/commit/12f407c77e8de9565cbbe38f6f37b155f23668ff))
* **storage:** keep the ADLS storage account on profile updates, and check the credential type for every storage type ([#2311](https://github.com/lakekeeper/lakekeeper/issues/2311)) ([40a4628](https://github.com/lakekeeper/lakekeeper/commit/40a462844bd0e3b3c218b17b66d66dddf4f6f04f))
* **storage:** keep trailing spaces in ADLS paths and refuse trailing dots ([#2456](https://github.com/lakekeeper/lakekeeper/issues/2456)) ([015778e](https://github.com/lakekeeper/lakekeeper/commit/015778e7fc1a9109b222765b596fe55a86d65c3f))
* **storage:** S3 and STACKIT profiles of one bucket overlap; bound soft-delete expiration ([#2317](https://github.com/lakekeeper/lakekeeper/issues/2317)) ([b205a41](https://github.com/lakekeeper/lakekeeper/commit/b205a414fc9f759d401d2df04cbdedfd21342fe8))
* **table-health:** count only the equality deletes that apply to a data file ([#2496](https://github.com/lakekeeper/lakekeeper/issues/2496)) ([a4cdb39](https://github.com/lakekeeper/lakekeeper/commit/a4cdb39e501f82c32a6e934100bfed6fe0c07604))
* **table-health:** fix issues found in stress tests ([#2474](https://github.com/lakekeeper/lakekeeper/issues/2474)) ([2e4f23a](https://github.com/lakekeeper/lakekeeper/commit/2e4f23a5326b0aea39e2e871bc54af69a46cea0e))
* **table-health:** give up on a table after 10 failed tries ([#2500](https://github.com/lakekeeper/lakekeeper/issues/2500)) ([a5bac16](https://github.com/lakekeeper/lakekeeper/commit/a5bac16f5084c57e496eb49aedd18c87f1925d69))
* **table-health:** stop evaluating a table after its worker died twice ([#2502](https://github.com/lakekeeper/lakekeeper/issues/2502)) ([d6d1ca0](https://github.com/lakekeeper/lakekeeper/commit/d6d1ca0d0e7695c4092233b3dbfdd4e5b536fe22))
* **tables:** a table can remove  write.metadata.path ([#2323](https://github.com/lakekeeper/lakekeeper/issues/2323)) ([4c28e1f](https://github.com/lakekeeper/lakekeeper/commit/4c28e1f460010151c4c284700749dc8fac1f623d))
* **tables:** answer an updateTable retry without running loadTable ([#2461](https://github.com/lakekeeper/lakekeeper/issues/2461)) ([c51c4a4](https://github.com/lakekeeper/lakekeeper/commit/c51c4a436e303ac26731bfb333fa669ef004fb2b))
* **tables:** create and register tables through one shared path ([#2473](https://github.com/lakekeeper/lakekeeper/issues/2473)) ([c4147e1](https://github.com/lakekeeper/lakekeeper/commit/c4147e1d5866d9110b93d3f2d59d9b5887b8d254))
* **tables:** refuse a gzip metadata file that decompresses to more than 512 MiB ([#2322](https://github.com/lakekeeper/lakekeeper/issues/2322)) ([21c94e7](https://github.com/lakekeeper/lakekeeper/commit/21c94e7f597f61dbf9a3d7dad125c1bd66d0b87c))
* **tables:** save statistics set again for a snapshot ([#2379](https://github.com/lakekeeper/lakekeeper/issues/2379)) ([8de9682](https://github.com/lakekeeper/lakekeeper/commit/8de96824277f41c4c6f757bf31d181efea4fe983))
* **tasks:** a table shows only the tasks of its own lifetime ([#2372](https://github.com/lakekeeper/lakekeeper/issues/2372)) ([778c720](https://github.com/lakekeeper/lakekeeper/commit/778c72087d90f139b559ca4e6374aa87f7310e01))
* **tasks:** headless workers leave schedules, endpoint statistics and change-log pruning to the API processes ([#2281](https://github.com/lakekeeper/lakekeeper/issues/2281)) ([04526c4](https://github.com/lakekeeper/lakekeeper/commit/04526c4befd2516d450ba175c65b89023fddad2b))
* **tasks:** let run-at move a task to an earlier time more than 365 days ahead ([#2453](https://github.com/lakekeeper/lakekeeper/issues/2453)) ([cc3ddc1](https://github.com/lakekeeper/lakekeeper/commit/cc3ddc18bc83c649116f8d639665f5df1db93141))
* **tasks:** refuse postponing tasks of queues without a schedule endpoint ([#2445](https://github.com/lakekeeper/lakekeeper/issues/2445)) ([70fafbd](https://github.com/lakekeeper/lakekeeper/commit/70fafbdbadf115824fdcc42236a01a93c2b12573))
* **tasks:** reject a heartbeat timeout below one second ([#2479](https://github.com/lakekeeper/lakekeeper/issues/2479)) ([213cfd7](https://github.com/lakekeeper/lakekeeper/commit/213cfd75f7b56ee22cd95be050c47a2717bd7837))
* **tasks:** return 404 when reading the config of a queue the server does not have ([#2280](https://github.com/lakekeeper/lakekeeper/issues/2280)) ([050734e](https://github.com/lakekeeper/lakekeeper/commit/050734e4d95e91ca1af25c1877e92a313d228998))
* **tests:** fall back to a Maven Central mirror for Spark jars, poll for purged locations, and ignore a lockfile-only advisory ([#2285](https://github.com/lakekeeper/lakekeeper/issues/2285)) ([f69b994](https://github.com/lakekeeper/lakekeeper/commit/f69b994f5f29b70b8201fe56dd57c964a1303a85))
* **ui:** serve the console files unchanged and render only index.html per request ([#2346](https://github.com/lakekeeper/lakekeeper/issues/2346)) ([ad0aec3](https://github.com/lakekeeper/lakekeeper/commit/ad0aec34046d7931d46ba0d3b45f9acde42fe2ba))
* **ui:** turn off in-app surveys; LAKEKEEPER__UI__ENABLE_SURVEYS is ignored ([#2371](https://github.com/lakekeeper/lakekeeper/issues/2371)) ([210e79b](https://github.com/lakekeeper/lakekeeper/commit/210e79b5451382801ac8162398930acc20f2dd3b))
* **views:** registerView refuses engine owner properties for every client ([#2411](https://github.com/lakekeeper/lakekeeper/issues/2411)) ([324627a](https://github.com/lakekeeper/lakekeeper/commit/324627a853f222bf831d733e70da4fdb7cbfa280))


### Documentation

* a forced warehouse delete still needs an empty warehouse ([0b7ab28](https://github.com/lakekeeper/lakekeeper/commit/0b7ab28489e50197d696b23c957db45a12997abe))
* **admission:** token claims grant the check's role; checks without body ([#2387](https://github.com/lakekeeper/lakekeeper/issues/2387)) ([340599d](https://github.com/lakekeeper/lakekeeper/commit/340599d6f776a178d9cbfb0803996bd73b4bb01f))
* **agents:** don't re-encode the OpenFGA model in Rust ([95b9775](https://github.com/lakekeeper/lakekeeper/commit/95b9775c566b47e89cce4bc44157bc5ed90d9136))
* **audit:** drop the dialect version from the schema download link ([#2361](https://github.com/lakekeeper/lakekeeper/issues/2361)) ([de05865](https://github.com/lakekeeper/lakekeeper/commit/de05865c69e35ce0ce71b48431febc480de3b9f3))
* **authentication:** access tokens must be JWTs, without an upvote link ([530dc85](https://github.com/lakekeeper/lakekeeper/commit/530dc85323a1a88f8050e691c44f153d13333f95))
* **cedar:** navigation from grants ([#2293](https://github.com/lakekeeper/lakekeeper/issues/2293)) ([c5afdba](https://github.com/lakekeeper/lakekeeper/commit/c5afdba374fb6a53b07a735ed7ad8c775cb4b79e))
* **cedar:** shorter Cedar page with action groups, stored policies and failing policies ([#2495](https://github.com/lakekeeper/lakekeeper/issues/2495)) ([0f80d23](https://github.com/lakekeeper/lakekeeper/commit/0f80d232e8949572cd23dd890e92a68de8156d76))
* expiry and orphan-file removal skip a table whose location holds a Paimon table ([8ba83d1](https://github.com/lakekeeper/lakekeeper/commit/8ba83d16b02b822aa9728e8b0862d1b562443a9e))
* interactive Lakekeeper+ tours on the home page, Optimize and Cedar pages ([#2471](https://github.com/lakekeeper/lakekeeper/issues/2471)) ([99c54ea](https://github.com/lakekeeper/lakekeeper/commit/99c54ea093170a600b305a10dd43bad886a99c76))
* **maintenance:** turn table maintenance on by default from the server ([5213d4a](https://github.com/lakekeeper/lakekeeper/commit/5213d4adf18c91882675dc27b23afc4c31eb8580))
* optimize skips tables partitioned by the value of a uuid column ([0adf6ae](https://github.com/lakekeeper/lakekeeper/commit/0adf6ae20f28b8278aa68483d390745412736c89))
* optimize workers follow the chart's keda and spill values ([e230d00](https://github.com/lakekeeper/lakekeeper/commit/e230d0082beeebc98a20e8da9d55d22d611e9dfa))
* optimize, snapshot expiry and orphan-file removal skip tables that Paimon mirrors ([747f302](https://github.com/lakekeeper/lakekeeper/commit/747f302da8e8d6dec6401e49f3470539301cd8f5))
* **optimize:** name the delete file format among the tables compaction skips ([#2449](https://github.com/lakekeeper/lakekeeper/issues/2449)) ([e3472f0](https://github.com/lakekeeper/lakekeeper/commit/e3472f001c3bced6a5fb99fb2fd8f142d080da8f))
* **postgres:** recommend statement and idle-in-transaction timeouts ([#2447](https://github.com/lakekeeper/lakekeeper/issues/2447)) ([50b2b96](https://github.com/lakekeeper/lakekeeper/commit/50b2b96bd4afb72e1c1f49d1b30a19475408dd2e))
* release notes for 0.15.2 ([79ea5b3](https://github.com/lakekeeper/lakekeeper/commit/79ea5b3bed518660ff610a58cd2c10ebc119ee00))
* release notes for 0.15.3 ([#2400](https://github.com/lakekeeper/lakekeeper/issues/2400)) ([ed72621](https://github.com/lakekeeper/lakekeeper/commit/ed72621dc2d0573d19357b206aa1e453e97d3758))
* snapshot expiry and orphan-file removal skip tables with a retention value that is not a whole number ([8524b93](https://github.com/lakekeeper/lakekeeper/commit/8524b93346a91bd317de9960c2a1645c211c7b05))
* standing optimize workers and choosing between KEDA and standing ([#2329](https://github.com/lakekeeper/lakekeeper/issues/2329)) ([8b86aef](https://github.com/lakekeeper/lakekeeper/commit/8b86aeffd9aed02f99abe068c30340d5292baaaf))
* update OLake Go integration docs ([#2191](https://github.com/lakekeeper/lakekeeper/issues/2191)) ([5a3c590](https://github.com/lakekeeper/lakekeeper/commit/5a3c5902d76d2d2850faa4a9c29d09e9f22feaf7))


### Miscellaneous Chores

* 0.15.x docs ([9124ea8](https://github.com/lakekeeper/lakekeeper/commit/9124ea8188cbebce0904078530310b9f11c60d87))
* breaking means users or operators must act ([4f7c86e](https://github.com/lakekeeper/lakekeeper/commit/4f7c86e1cf069b67ab7e640e0055c7e6bccc34d3))
* build tests faster with less debug info and one integration test binary ([#2303](https://github.com/lakekeeper/lakekeeper/issues/2303)) ([404752b](https://github.com/lakekeeper/lakekeeper/commit/404752b4bfa038b8e0492584acc0fb458367c72c))
* **ci:** build the server image once per push and skip image-based suites on the release PR for main ([#2271](https://github.com/lakekeeper/lakekeeper/issues/2271)) ([08b67d7](https://github.com/lakekeeper/lakekeeper/commit/08b67d7d2a8cd8816ba04a9769e62081f35a5680))
* **ci:** run fewer Spark versions on pull requests and cancel superseded release runs ([#2291](https://github.com/lakekeeper/lakekeeper/issues/2291)) ([388b768](https://github.com/lakekeeper/lakekeeper/commit/388b768e153fc1e48acfbf681fa168c105123a64))
* **ci:** run the cloud storage tests on pushes and on pull requests that change storage ([#2313](https://github.com/lakekeeper/lakekeeper/issues/2313)) ([3cc6bcb](https://github.com/lakekeeper/lakekeeper/commit/3cc6bcbf9fe21cee2f67c8058be1c9c02fdf41fa))
* **deps:** bump iceberg-rust to lakekeeper-main-2026-12-18 ([#2443](https://github.com/lakekeeper/lakekeeper/issues/2443)) ([559f7b1](https://github.com/lakekeeper/lakekeeper/commit/559f7b18b82c5d8dc61729e397a960b93d1b7338))
* **deps:** bump libz-sys and ignore the unreachable zip and chrono advisories ([#2324](https://github.com/lakekeeper/lakekeeper/issues/2324)) ([f671033](https://github.com/lakekeeper/lakekeeper/commit/f671033e1d2e5f57fd97f5583dbdd9b455acdd63))
* **deps:** update rust crate jsonwebtoken to v12 ([#2288](https://github.com/lakekeeper/lakekeeper/issues/2288)) ([dcb5624](https://github.com/lakekeeper/lakekeeper/commit/dcb5624eaf6e5d290db4ec61fd6e446b33897a7d))
* **deps:** update rust crates (non-major, 1.x+) ([#1806](https://github.com/lakekeeper/lakekeeper/issues/1806)) ([174c167](https://github.com/lakekeeper/lakekeeper/commit/174c167b2c3ca4d703781e4e925500b4ccef9e39))
* **docs:** add 0.15.1 release notes ([#2314](https://github.com/lakekeeper/lakekeeper/issues/2314)) ([99b7dfc](https://github.com/lakekeeper/lakekeeper/commit/99b7dfcb18f0fa14369f4be4c0a648fcf84e77b6))
* **docs:** align the OpenFGA model comments with the authorization docs ([#2337](https://github.com/lakekeeper/lakekeeper/issues/2337)) ([b31a7df](https://github.com/lakekeeper/lakekeeper/commit/b31a7dfa52f053e77d4a00342610f73373bebe10))
* **docs:** Sync documentation from lakekeeper plus ([#2261](https://github.com/lakekeeper/lakekeeper/issues/2261)) ([03cfe3e](https://github.com/lakekeeper/lakekeeper/commit/03cfe3edb4c94a1161db412a79379c1c7912319f))
* **docs:** Sync documentation from lakekeeper plus ([#2267](https://github.com/lakekeeper/lakekeeper/issues/2267)) ([b73d5f8](https://github.com/lakekeeper/lakekeeper/commit/b73d5f8083a690ca4f533559e6ef3cbc6fbc13d6))
* **docs:** Sync documentation from lakekeeper plus ([#2290](https://github.com/lakekeeper/lakekeeper/issues/2290)) ([0318bd3](https://github.com/lakekeeper/lakekeeper/commit/0318bd30f96d11a256b92574795a56cb4553ae5b))
* **docs:** Sync documentation from lakekeeper plus ([#2302](https://github.com/lakekeeper/lakekeeper/issues/2302)) ([bb94a2f](https://github.com/lakekeeper/lakekeeper/commit/bb94a2fc0e9556ad0bba69d71eccc86bba1b3082))
* **docs:** Sync documentation from lakekeeper plus ([#2351](https://github.com/lakekeeper/lakekeeper/issues/2351)) ([98e3ef5](https://github.com/lakekeeper/lakekeeper/commit/98e3ef5e33edc773b1bdc2c0e2da3f3d4ba23895))
* **docs:** Sync documentation from lakekeeper plus ([#2403](https://github.com/lakekeeper/lakekeeper/issues/2403)) ([cbdc8db](https://github.com/lakekeeper/lakekeeper/commit/cbdc8dbeef868e8b080776e2e347c5543c63fdb6))
* new relations for custom OpenFGA models are not breaking ([c198756](https://github.com/lakekeeper/lakekeeper/commit/c1987564277ba96f1f39e0f57627189f51886a71))
* only behaviour changes users see are breaking ([05da60b](https://github.com/lakekeeper/lakekeeper/commit/05da60ba0cd176c2a87c62de197b3e15d931954b))
* **openfga:** openfga-client 0.7, http token endpoints need opt-in ([#2383](https://github.com/lakekeeper/lakekeeper/issues/2383)) ([feafeaa](https://github.com/lakekeeper/lakekeeper/commit/feafeaabae30168048cf65a1be0274589cfb2394))
* **release:** clear the audit format fragments shipped in 0.15.0 ([#2260](https://github.com/lakekeeper/lakekeeper/issues/2260)) ([24bdade](https://github.com/lakekeeper/lakekeeper/commit/24bdaded75a41f2a8da69706e3de9087978e6c55))
* rename service/identifier/generic.rs to entity_id.rs ([#2380](https://github.com/lakekeeper/lakekeeper/issues/2380)) ([4764d40](https://github.com/lakekeeper/lakekeeper/commit/4764d4044176221e7814efb428a5362c00aeb8c8))
* run Postgres tests on copies of a migrated template database ([#2308](https://github.com/lakekeeper/lakekeeper/issues/2308)) ([7f770e0](https://github.com/lakekeeper/lakekeeper/commit/7f770e06db85ff064806fbf00d79632bd24a3d64))
* share the graphify knowledge graph with the team ([#2331](https://github.com/lakekeeper/lakekeeper/issues/2331)) ([4054ae9](https://github.com/lakekeeper/lakekeeper/commit/4054ae96775158fc47ab61845b9e9f0852d71e4e))
* **storage:** send vended credentials to responses through one release point ([#2463](https://github.com/lakekeeper/lakekeeper/issues/2463)) ([d708ace](https://github.com/lakekeeper/lakekeeper/commit/d708ace6fdad90f335dfdb67b02e9f3b6f342d34))
* **table-health:** run all table health work in the table_health queue ([#2491](https://github.com/lakekeeper/lakekeeper/issues/2491)) ([5b94203](https://github.com/lakekeeper/lakekeeper/commit/5b9420308001a0f91c3cdc6b3cbc44971f631dd8))
* **ui:** bump console to v0.34.0; drop the surveys setting ([#2374](https://github.com/lakekeeper/lakekeeper/issues/2374)) ([7d6f17f](https://github.com/lakekeeper/lakekeeper/commit/7d6f17f75cb7ce39c762c5c1d56ae0fa51707cee))
* unbreak release workflow and add `cargo check --release ...` to CI ([#2366](https://github.com/lakekeeper/lakekeeper/issues/2366)) ([4faedfa](https://github.com/lakekeeper/lakekeeper/commit/4faedfa512792a954e88f8b9940b5cbbacbc7e51))
* **views:** build an empty default namespace with NamespaceIdent::empty() ([#2428](https://github.com/lakekeeper/lakekeeper/issues/2428)) ([3b8e716](https://github.com/lakekeeper/lakekeeper/commit/3b8e716d26c6cf210dc812928bc7be9c5d0e1d43))

## [0.15.0](https://github.com/lakekeeper/lakekeeper/compare/v0.14.0...v0.15.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **bin:** serve checks that the database is migrated unless --force-start is given ([#2256](https://github.com/lakekeeper/lakekeeper/issues/2256))
* **views:** switching a view between DEFINER and INVOKER needs change_security_mode ([#2254](https://github.com/lakekeeper/lakekeeper/issues/2254))
* **authz:** registering a table needs a right on the warehouse, and vended credentials match what the caller may read and write ([#2249](https://github.com/lakekeeper/lakekeeper/issues/2249))
* **views:** view responses carry no storage credentials or storage settings ([#2247](https://github.com/lakekeeper/lakekeeper/issues/2247))
* **openfga:** `write` privilege; `create` no longer shows what is inside ([#2240](https://github.com/lakekeeper/lakekeeper/issues/2240))
* **views:** an INVOKER view inside a DEFINER view runs as the caller ([#2242](https://github.com/lakekeeper/lakekeeper/issues/2242))
* **authz:** skipping soft deletion needs `ModifySoftDeletion` on the warehouse ([#2239](https://github.com/lakekeeper/lakekeeper/issues/2239))
* **opa-bridge:** require commit on the existing table or view for CREATE OR REPLACE
* **opa-bridge:** require read_data for metadata tables that show data values
* **openfga:** use the configured authorization model version and check it at startup ([#2214](https://github.com/lakekeeper/lakekeeper/issues/2214))
* **views:** protect trino.run-as-owner and DEFINER view versions by default ([#2212](https://github.com/lakekeeper/lakekeeper/issues/2212))
* **audit:** send operation records through the event dispatcher ([#2177](https://github.com/lakekeeper/lakekeeper/issues/2177))
* **s3:** enforce the AWS system identity rules on every use ([#2174](https://github.com/lakekeeper/lakekeeper/issues/2174))
* **gcs:** use Google's official Rust SDK for Cloud Storage ([#2159](https://github.com/lakekeeper/lakekeeper/issues/2159))
* **tasks:** task schedules, retry decisions and resource demand ([#2147](https://github.com/lakekeeper/lakekeeper/issues/2147))
* **kafka:** remove Kerberos (GSSAPI) support for Kafka ([#2108](https://github.com/lakekeeper/lakekeeper/issues/2108))

### Features

* **admission:** let gates test token claims against a rule ([#2225](https://github.com/lakekeeper/lakekeeper/issues/2225)) ([f6b5e9c](https://github.com/lakekeeper/lakekeeper/commit/f6b5e9c373a3aa35c51830ed7aa44a325768e5a0))
* allow contributors to self-assign issues ([#2143](https://github.com/lakekeeper/lakekeeper/issues/2143)) ([6e85c7a](https://github.com/lakekeeper/lakekeeper/commit/6e85c7a4acef544a4b7427ae1d4579f504d2eb3b))
* **api:** store endpoint names as text and let extensions add management routes ([#2138](https://github.com/lakekeeper/lakekeeper/issues/2138)) ([7b3224c](https://github.com/lakekeeper/lakekeeper/commit/7b3224ca2c4e5fb1f5627485153ce7f87092544b))
* **audit:** 🚀 add a per-record event_id to every audit record ([#2203](https://github.com/lakekeeper/lakekeeper/issues/2203)) ([b8d435a](https://github.com/lakekeeper/lakekeeper/commit/b8d435a9c5ea9091d08f8ac177be1bf7da3e4303))
* **audit:** record the soft-deletion skip check as its own record ([#2248](https://github.com/lakekeeper/lakekeeper/issues/2248)) ([edb712a](https://github.com/lakekeeper/lakekeeper/commit/edb712ace5f3d54b162c789c79f2f2c2428b1388))
* **audit:** send operation records through the event dispatcher ([#2177](https://github.com/lakekeeper/lakekeeper/issues/2177)) ([2f63b3b](https://github.com/lakekeeper/lakekeeper/commit/2f63b3b0e3b0427e9c6cefba98a59263513e0897))
* **authz:** ask update_storage_credential when the storage credential changes ([#2241](https://github.com/lakekeeper/lakekeeper/issues/2241)) ([411a18d](https://github.com/lakekeeper/lakekeeper/commit/411a18d5ae29245ab17f2f5e32783da896cabf32))
* **authz:** registering a table needs a right on the warehouse, and vended credentials match what the caller may read and write ([#2249](https://github.com/lakekeeper/lakekeeper/issues/2249)) ([005927a](https://github.com/lakekeeper/lakekeeper/commit/005927a711b4ebd98d48d24836bbd9255f5dce36))
* **authz:** skipping soft deletion needs `ModifySoftDeletion` on the warehouse ([#2239](https://github.com/lakekeeper/lakekeeper/issues/2239)) ([2bb3f38](https://github.com/lakekeeper/lakekeeper/commit/2bb3f387245649f020beb123b91189757808e7a5))
* **authz:** write_data allows commits without updates; a commit to astaged table needs modify ([#2230](https://github.com/lakekeeper/lakekeeper/issues/2230)) ([7b1e679](https://github.com/lakekeeper/lakekeeper/commit/7b1e6794794d1fc91f43df8ad15751bb7e9c114d))
* **catalog:** write no new metadata for a table commit that changes nothing ([#2229](https://github.com/lakekeeper/lakekeeper/issues/2229)) ([f8ee2ff](https://github.com/lakekeeper/lakekeeper/commit/f8ee2ff67239066e8fd8c593ec247daa06370e3a))
* Distributed Cache Invalidation ([#2157](https://github.com/lakekeeper/lakekeeper/issues/2157)) ([5b517a5](https://github.com/lakekeeper/lakekeeper/commit/5b517a54146a9da383c4a8d89d8e28e328996b6d))
* **gcs:** use Google's official Rust SDK for Cloud Storage ([#2159](https://github.com/lakekeeper/lakekeeper/issues/2159)) ([e75b43d](https://github.com/lakekeeper/lakekeeper/commit/e75b43d0b31aa0ab17b22ca52c8ed2afc16d87d0))
* **kafka:** remove Kerberos (GSSAPI) support for Kafka ([#2108](https://github.com/lakekeeper/lakekeeper/issues/2108)) ([393ef82](https://github.com/lakekeeper/lakekeeper/commit/393ef822e4fce812898a6689ba0ef62ab1410af4))
* **maintenance:** instance admins switch a process into and out of read-only at runtime ([#2156](https://github.com/lakekeeper/lakekeeper/issues/2156)) ([b2eb409](https://github.com/lakekeeper/lakekeeper/commit/b2eb409f140f0f04206d4053527965f751b9163a))
* **opa-bridge:** make the list_everything shortcut for tables and views optional ([#2153](https://github.com/lakekeeper/lakekeeper/issues/2153)) ([790bd1a](https://github.com/lakekeeper/lakekeeper/commit/790bd1a4783da5bf937db8a68004d44faf0649a8))
* **openfga:** `write` privilege; `create` no longer shows what is inside ([#2240](https://github.com/lakekeeper/lakekeeper/issues/2240)) ([c09c9e1](https://github.com/lakekeeper/lakekeeper/commit/c09c9e1e7909837c9757e6de62a28302ee631e20))
* **openfga:** add a write privilege for data changes without structure/schema changes ([#2115](https://github.com/lakekeeper/lakekeeper/issues/2115)) ([758445c](https://github.com/lakekeeper/lakekeeper/commit/758445cdb12ffc80a390126618618af0b3a40b69))
* **openfga:** rename the write privilege to write_data ([#2228](https://github.com/lakekeeper/lakekeeper/issues/2228)) ([19d3d35](https://github.com/lakekeeper/lakekeeper/commit/19d3d35b275b1b51f4c77129010f6d2b33c1c633))
* **pg-performance:** start read transactions in one round trip ([#2146](https://github.com/lakekeeper/lakekeeper/issues/2146)) ([de33178](https://github.com/lakekeeper/lakekeeper/commit/de33178d2404e7d8e08952dc0cdd36a45e27566f))
* **storage:** optionally add a principal to the STS session policy ([#2139](https://github.com/lakekeeper/lakekeeper/issues/2139)) ([3ffdfd3](https://github.com/lakekeeper/lakekeeper/commit/3ffdfd39d318b851cf9e32259639949d892525cd))
* **tasks:** count task attempts that time out ([#2206](https://github.com/lakekeeper/lakekeeper/issues/2206)) ([62ae3b4](https://github.com/lakekeeper/lakekeeper/commit/62ae3b47d8c7f0de4c60c5a8a203d507352108d0))
* **tasks:** drain on shutdown, idle exit and max lifetime for task workers ([#2186](https://github.com/lakekeeper/lakekeeper/issues/2186)) ([907a2ef](https://github.com/lakekeeper/lakekeeper/commit/907a2ef001bceab55f60ec7e56537b2281895a0d))
* **tasks:** let a queue refuse a config when it is saved ([#2179](https://github.com/lakekeeper/lakekeeper/issues/2179)) ([8d47ab1](https://github.com/lakekeeper/lakekeeper/commit/8d47ab189ac6349d0fc17b5894ab5249518425d2))
* **tasks:** let task queues cancel their tasks when the warehouse is… ([#2130](https://github.com/lakekeeper/lakekeeper/issues/2130)) ([5355a1b](https://github.com/lakekeeper/lakekeeper/commit/5355a1bbbe7c37bd9ffc16b889874a294250923d))
* **tasks:** record a task failure with an explicit retry decision ([#2161](https://github.com/lakekeeper/lakekeeper/issues/2161)) ([5526753](https://github.com/lakekeeper/lakekeeper/commit/5526753470bc3b03d5e905598df60775794b4718))
* **tasks:** report queue demand per class for autoscalers ([#2187](https://github.com/lakekeeper/lakekeeper/issues/2187)) ([15ad908](https://github.com/lakekeeper/lakekeeper/commit/15ad908c5da19d1801c070e6d095d3bb4434e4a5))
* **tasks:** report the age of the oldest due task per queue ([#2190](https://github.com/lakekeeper/lakekeeper/issues/2190)) ([554234f](https://github.com/lakekeeper/lakekeeper/commit/554234fe0c5d98f9e29de14eaf20afa68161dd1c))
* **tasks:** task schedules, retry decisions and resource demand ([#2147](https://github.com/lakekeeper/lakekeeper/issues/2147)) ([2e43ea6](https://github.com/lakekeeper/lakekeeper/commit/2e43ea6cb818a24f9be96c97c0aa70292a65eeb2))
* **tasks:** tell running tasks that a drain started ([#2202](https://github.com/lakekeeper/lakekeeper/issues/2202)) ([81d1b25](https://github.com/lakekeeper/lakekeeper/commit/81d1b2509cb106ce82924552a6e2596d9f7b0d44))
* **ui:** bump console to v0.28.0 ([#2227](https://github.com/lakekeeper/lakekeeper/issues/2227)) ([c674a3b](https://github.com/lakekeeper/lakekeeper/commit/c674a3bccababed0fa317e8b9627499788462951))
* **ui:** console v0.29.0 ([#2258](https://github.com/lakekeeper/lakekeeper/issues/2258)) ([d7fb2ec](https://github.com/lakekeeper/lakekeeper/commit/d7fb2ecef476e5bcbac550189fc3ecb8112513b2))
* **views:** protect trino.run-as-owner and DEFINER view versions by default ([#2212](https://github.com/lakekeeper/lakekeeper/issues/2212)) ([f70a047](https://github.com/lakekeeper/lakekeeper/commit/f70a047bb00491219d62b90424f4bdc5674b5293))
* **views:** switching a view between DEFINER and INVOKER needs change_security_mode ([#2254](https://github.com/lakekeeper/lakekeeper/issues/2254)) ([b4660f6](https://github.com/lakekeeper/lakekeeper/commit/b4660f6a035627ea6254b92cbeb20fad1f52cd1f))


### Bug Fixes

* **bin:** publish allocator metrics when started through debug.auto_serve ([#2231](https://github.com/lakekeeper/lakekeeper/issues/2231)) ([20ec1b3](https://github.com/lakekeeper/lakekeeper/commit/20ec1b314afd516a0dbf72a78f175e55ccc984fb))
* **bin:** serve checks that the database is migrated unless --force-start is given ([#2256](https://github.com/lakekeeper/lakekeeper/issues/2256)) ([3f159b5](https://github.com/lakekeeper/lakekeeper/commit/3f159b5ef47904fee820fac0f21fea9591a45d46))
* **catalog:** keep prepared resources when the outcome of COMMIT is unknown ([#2176](https://github.com/lakekeeper/lakekeeper/issues/2176)) ([7b9e47c](https://github.com/lakekeeper/lakekeeper/commit/7b9e47cc530149dd53d5e1656dc03d60084c549a))
* **catalog:** preserve commas in quoted entity tags ([#2223](https://github.com/lakekeeper/lakekeeper/issues/2223)) ([e20fe65](https://github.com/lakekeeper/lakekeeper/commit/e20fe65f7ff30a77866a52a3f191dc75879b14dd))
* **catalog:** refuse '+' and control characters in new names ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **catalog:** refuse a commit that removes the snapshot of a ref it does not remove ([#2185](https://github.com/lakekeeper/lakekeeper/issues/2185)) ([259d178](https://github.com/lakekeeper/lakekeeper/commit/259d178891eaa872c695569738469dc8332d8a7d))
* **commit:** answer a snapshot built on outdated table metadata with 409 ([#2218](https://github.com/lakekeeper/lakekeeper/issues/2218)) ([6ccb8b5](https://github.com/lakekeeper/lakekeeper/commit/6ccb8b59d5161baa1647254127f74edae6b05864))
* **commit:** store the server clock as last-updated-ms ([#2220](https://github.com/lakekeeper/lakekeeper/issues/2220)) ([233b067](https://github.com/lakekeeper/lakekeeper/commit/233b067c99348f3710a9c8fc0fb96af8d595413d))
* **deps:** bump ctutils for RUSTSEC-2026-0385 ([e3bb4d1](https://github.com/lakekeeper/lakekeeper/commit/e3bb4d16506857739b2646a4d59b402ca3877d0f))
* **deps:** bump libz-sys to 1.1.31 for RUSTSEC-2026-0418 ([#2207](https://github.com/lakekeeper/lakekeeper/issues/2207)) ([79d9168](https://github.com/lakekeeper/lakekeeper/commit/79d9168ed17d2c92b361da0fca28950db88a9832))
* **deps:** bump rustls to 0.23.46 and chacha20 to 0.10.2 ([#2125](https://github.com/lakekeeper/lakekeeper/issues/2125)) ([83d7553](https://github.com/lakekeeper/lakekeeper/commit/83d75531d38c3cabcd15e059a85feeba5933dceb))
* **deps:** bump tokio for RUSTSEC-2026-0386 ([1d8856a](https://github.com/lakekeeper/lakekeeper/commit/1d8856ae0d0de3403634e9feeae0581b85cee183))
* **deps:** bump webpki crates for RUSTSEC-2026-0381, -0382 and -0383 ([a465b8e](https://github.com/lakekeeper/lakekeeper/commit/a465b8eb9f7260f02e47240ce6b9e55b677cbf06))
* **deps:** drop aws-sdk-s3 sigv4a feature for RUSTSEC-2026-0387 ([#2166](https://github.com/lakekeeper/lakekeeper/issues/2166)) ([e862934](https://github.com/lakekeeper/lakekeeper/commit/e8629342f2f44ecd51d8ddb98dcb1b3542957ecc))
* **deps:** update the AWS SDK, which drops the unmaintained pin-utils (RUSTSEC-2026-0441) ([#2250](https://github.com/lakekeeper/lakekeeper/issues/2250)) ([1c6a5f2](https://github.com/lakekeeper/lakekeeper/commit/1c6a5f2b835d97c868ab1c6d3ba93faaa47934e3))
* **docs:** pin Redoc to v2.5.4 so the API pages render again ([#2149](https://github.com/lakekeeper/lakekeeper/issues/2149)) ([b9da6b5](https://github.com/lakekeeper/lakekeeper/commit/b9da6b5a98ca29157492d5bc65454892ca2eca2f))
* include forwarded port for ipv6 hosts ([#2224](https://github.com/lakekeeper/lakekeeper/issues/2224)) ([7bb82b5](https://github.com/lakekeeper/lakekeeper/commit/7bb82b5bf2fd7fe5dfebc21a92cc2a8698d6d822))
* **io:** avoid duplicate slash when extending locations ([#2221](https://github.com/lakekeeper/lakekeeper/issues/2221)) ([b3e6aff](https://github.com/lakekeeper/lakekeeper/commit/b3e6aff3faef93d6f2400ba529f2eb7661cfb827))
* **io:** count objects with unusual names when checking that a location is empty ([#2246](https://github.com/lakekeeper/lakekeeper/issues/2246)) ([388ace9](https://github.com/lakekeeper/lakekeeper/commit/388ace97d4b0612f504a38a33f88671f3f4f3037))
* **io:** ignore @ in paths when extracting usernames ([#2141](https://github.com/lakekeeper/lakekeeper/issues/2141)) ([969b8e9](https://github.com/lakekeeper/lakekeeper/commit/969b8e9472458b2a017d8fb61b7c72ec8ec27ba2))
* **io:** limit bulk deletes per storage endpoint, bound S3 and ADLS requests ([#2165](https://github.com/lakekeeper/lakekeeper/issues/2165)) ([7e5fd6a](https://github.com/lakekeeper/lakekeeper/commit/7e5fd6a5e2341dab83bdc57cee740fdcaf589f9f))
* **management:** resolve by-name permission checks to the live table or view ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **namespace:** recursive delete with purge also removes the files of generic tables ([#2243](https://github.com/lakekeeper/lakekeeper/issues/2243)) ([b14678f](https://github.com/lakekeeper/lakekeeper/commit/b14678fdb6078e6e9fab93d5c1d065a8beec2b99))
* **opa-bridge:** `$snapshots` needs read_data; comments on views ask commit ([#2238](https://github.com/lakekeeper/lakekeeper/issues/2238)) ([8da986d](https://github.com/lakekeeper/lakekeeper/commit/8da986d73e7193cb9ebaedb3735ee546cc4d1c60))
* **opa-bridge:** deny a batch check whose results are incomplete ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **opa-bridge:** describe Trino's purge and cascade in drop checks ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **opa-bridge:** match Trino's metadata-table names and check a view of the same name ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **opa-bridge:** refuse schema, table and view names that Trino or Lakekeeper rewrite ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **opa-bridge:** require commit on the existing table or view for CREATE OR REPLACE ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **opa-bridge:** require read_data for metadata tables that show data values ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **openapi:** declare x-project-id header on project-scoped endpoints ([#2252](https://github.com/lakekeeper/lakekeeper/issues/2252)) ([1eb0797](https://github.com/lakekeeper/lakekeeper/commit/1eb0797fe3b58ff7c9bf05aaedec5e2132bec514))
* **openapi:** restore discriminated storage credential unions ([#2194](https://github.com/lakekeeper/lakekeeper/issues/2194)) ([f65abcf](https://github.com/lakekeeper/lakekeeper/commit/f65abcf1985da4f17aba5478990c5ab63df96cc8))
* **openfga:** use the configured authorization model version and check it at startup ([#2214](https://github.com/lakekeeper/lakekeeper/issues/2214)) ([1acc609](https://github.com/lakekeeper/lakekeeper/commit/1acc609edaf1077d7e0e91717acf9181342d8cd2))
* **postgres:** carry the sqlx fix for a cancelled begin() leaving a transaction open ([#2209](https://github.com/lakekeeper/lakekeeper/issues/2209)) ([e3400f8](https://github.com/lakekeeper/lakekeeper/commit/e3400f870398483bab97004a6c09cf49057aa503))
* **postgres:** cascade table drops to every snapshot through a foreign key ([#2244](https://github.com/lakekeeper/lakekeeper/issues/2244)) ([e1ecc81](https://github.com/lakekeeper/lakekeeper/commit/e1ecc81d2fdd6ffb07691842914ffc7007a5f031))
* **postgres:** lock committed tables before writing their metadata ([#2219](https://github.com/lakekeeper/lakekeeper/issues/2219)) ([cd9eb4d](https://github.com/lakekeeper/lakekeeper/commit/cd9eb4dd70fa93aced792ef82f374f2e3ca8b10b))
* **postgres:** the migration check reads the tracker of the configured schema only ([#2257](https://github.com/lakekeeper/lakekeeper/issues/2257)) ([3c32455](https://github.com/lakekeeper/lakekeeper/commit/3c32455c10ff097dbf00216cdd157e553564420e))
* re-read Azure workload identity credentials for new token requests ([#2193](https://github.com/lakekeeper/lakekeeper/issues/2193)) ([c29fbcf](https://github.com/lakekeeper/lakekeeper/commit/c29fbcfdbc647175d8f26f1dbcd595e3c16fea62))
* refuse setting main to a tag, and write_data cannot finish a staged create ([#2233](https://github.com/lakekeeper/lakekeeper/issues/2233)) ([328ab77](https://github.com/lakekeeper/lakekeeper/commit/328ab771ffbc09e27fefe4617be3df7e50a5a212))
* return correct Cache-Control header values from S3 signer ([#2124](https://github.com/lakekeeper/lakekeeper/issues/2124)) ([0d9d2f3](https://github.com/lakekeeper/lakekeeper/commit/0d9d2f3b20c070eef29e5bf038ed6fd3201868cd))
* **s3-signer:** sign only allowlisted query parameters and headers ([#2102](https://github.com/lakekeeper/lakekeeper/issues/2102)) ([58520c8](https://github.com/lakekeeper/lakekeeper/commit/58520c86a131163d603f8fc4e21ed64491aabc0f))
* **s3-signer:** tell clients not to reuse read signatures ([#2232](https://github.com/lakekeeper/lakekeeper/issues/2232)) ([c4939b3](https://github.com/lakekeeper/lakekeeper/commit/c4939b386c12446ed65ac0fa1cf2f1b22b43bc7a))
* **s3:** cache the identity remote signing signs with ([#2170](https://github.com/lakekeeper/lakekeeper/issues/2170)) ([6eb29c5](https://github.com/lakekeeper/lakekeeper/commit/6eb29c53decc59992d1821978dd590a9aaab289b))
* **s3:** enforce the AWS system identity rules on every use ([#2174](https://github.com/lakekeeper/lakekeeper/issues/2174)) ([87e66e3](https://github.com/lakekeeper/lakekeeper/commit/87e66e37139fa524af640b19f994520a75cdb66b))
* **signer:** exclude unsigned headers regardless of name case ([#2104](https://github.com/lakekeeper/lakekeeper/issues/2104)) ([c1308f0](https://github.com/lakekeeper/lakekeeper/commit/c1308f08e9bad21fa3b85aac7ed83fa85d2e8c52))
* sort insert_snapshot_refs, remove early return and add 40P01 as retry-able error ([#2117](https://github.com/lakekeeper/lakekeeper/issues/2117)) ([7c007ff](https://github.com/lakekeeper/lakekeeper/commit/7c007ffce3a2ae5836dd65d493667c1a38b30efc))
* **tables:** a commit to a table that was soft-dropped meanwhile gets 404 ([#2251](https://github.com/lakekeeper/lakekeeper/issues/2251)) ([4c3fd92](https://github.com/lakekeeper/lakekeeper/commit/4c3fd92eda9123f61b36743c3f013ebc70a72904))
* **tasks:** expire soft-deleted tabulars in inactive warehouses ([#2151](https://github.com/lakekeeper/lakekeeper/issues/2151)) ([68cebec](https://github.com/lakekeeper/lakekeeper/commit/68cebec734dac5e2107e67efee67db2db9696824))
* **tasks:** list a table's tasks through the entity index ([#2172](https://github.com/lakekeeper/lakekeeper/issues/2172)) ([6025649](https://github.com/lakekeeper/lakekeeper/commit/6025649333d386a7c103568c154fdcbdee8a4c6f))
* **tasks:** pick the oldest due task without sorting the queue's backlog ([#2155](https://github.com/lakekeeper/lakekeeper/issues/2155)) ([059030f](https://github.com/lakekeeper/lakekeeper/commit/059030f30b1322dfce4162787563c2a52d778089))
* **ui:** preserve nested ui path segments ([#2119](https://github.com/lakekeeper/lakekeeper/issues/2119)) ([afed1cd](https://github.com/lakekeeper/lakekeeper/commit/afed1cde426ad72472def540ffaa8aebf283b437))
* **views:** an INVOKER view inside a DEFINER view runs as the caller ([#2242](https://github.com/lakekeeper/lakekeeper/issues/2242)) ([39a8544](https://github.com/lakekeeper/lakekeeper/commit/39a8544fc4de4e123091793f81391fc9ad1b2b61))
* **views:** create or move a view only to an empty location ([#2245](https://github.com/lakekeeper/lakekeeper/issues/2245)) ([ee8a4dc](https://github.com/lakekeeper/lakekeeper/commit/ee8a4dc99b774b259a486a3cb2dc4c38011724a2))
* **views:** view responses carry no storage credentials or storage settings ([#2247](https://github.com/lakekeeper/lakekeeper/issues/2247)) ([800fee6](https://github.com/lakekeeper/lakekeeper/commit/800fee6907767583c9ecf5b43f1b5c743a056be4))


### Documentation

* add security policy ([#2123](https://github.com/lakekeeper/lakekeeper/issues/2123)) ([b5afaf3](https://github.com/lakekeeper/lakekeeper/commit/b5afaf35291449eddad0bbce7959bec118111a5a))
* **admission:** document checks satisfied by token claims ([f8cca98](https://github.com/lakekeeper/lakekeeper/commit/f8cca98b3621b482ab66b855c10fdb525233875e))
* **api:** tasks that a warehouse delete cancels do not block it ([#2253](https://github.com/lakekeeper/lakekeeper/issues/2253)) ([dfc16b7](https://github.com/lakekeeper/lakekeeper/commit/dfc16b7510508da2737b8d1e510dad75ab8f5381))
* **authz-cedar:** document tabular move actions and the predefined move policies ([abae03a](https://github.com/lakekeeper/lakekeeper/commit/abae03aebfc5f4d4384b5f8df6ef70367259969c))
* **cedar:** failed policy refreshes keep pods healthy; document refresh metrics ([0771b01](https://github.com/lakekeeper/lakekeeper/commit/0771b01a545fcac41102ef44ded7f7715d830ec8))
* Entra ID service principals and users a directory does not know ([19f74be](https://github.com/lakekeeper/lakekeeper/commit/19f74be6a09e82fb2ab309be1e50ca07bbd423bf))
* **opa-bridge:** explain which files add_files can read ([45c69e7](https://github.com/lakekeeper/lakekeeper/commit/45c69e701f8eaa5a51279d0d37396c498d54edae))
* **spark:** use rest-catalog-purge for DROP TABLE … PURGE ([#2205](https://github.com/lakekeeper/lakekeeper/issues/2205)) ([358df02](https://github.com/lakekeeper/lakekeeper/commit/358df02d1b25d706c319269c70c88cbce586e65a))
* **storage:** recommend Storage Object User for GCS instead of Storage Admin ([#2114](https://github.com/lakekeeper/lakekeeper/issues/2114)) ([76fb1ca](https://github.com/lakekeeper/lakekeeper/commit/76fb1cad64a3689f267c626c5bb7e97219214be0))
* task workers on Kubernetes, and orphan removal retention and dry-run ([#2189](https://github.com/lakekeeper/lakekeeper/issues/2189)) ([5592a7b](https://github.com/lakekeeper/lakekeeper/commit/5592a7b389f021cd6ae27418f18dbbf3d588a0a3))


### Miscellaneous Chores

* 0.14.x docs ([69ec61f](https://github.com/lakekeeper/lakekeeper/commit/69ec61f129761ce607027581ad68a0fce5df1898))
* **ci:** start migration tests from the branch's last release ([#2132](https://github.com/lakekeeper/lakekeeper/issues/2132)) ([0b3fb12](https://github.com/lakekeeper/lakekeeper/commit/0b3fb1202eaf32a73b769c414dc563ab3795eccd))
* clean up after the 0.14.0 release and fix the Cedar tag docs ([#2096](https://github.com/lakekeeper/lakekeeper/issues/2096)) ([7643164](https://github.com/lakekeeper/lakekeeper/commit/7643164ec61578de2562c9c99633e835d2e61e1a))
* **deps:** bump iceberg-rust to lakekeeper-main-2026-11-01 ([#2208](https://github.com/lakekeeper/lakekeeper/issues/2208)) ([a6cb4ef](https://github.com/lakekeeper/lakekeeper/commit/a6cb4efb9b15305a7be5d69b3c6893499c6d26cd))
* **deps:** bump iceberg-rust to lakekeeper-main-2026-11-02 ([#2213](https://github.com/lakekeeper/lakekeeper/issues/2213)) ([e67b6d0](https://github.com/lakekeeper/lakekeeper/commit/e67b6d0a48a5eaf49554b97e81aea601be9b6bec))
* **deps:** bump iceberg-rust to the 2026-10-20 snapshot ([#2148](https://github.com/lakekeeper/lakekeeper/issues/2148)) ([f3769b2](https://github.com/lakekeeper/lakekeeper/commit/f3769b2942d0170b4a1978c60705fcffc2025c50))
* **deps:** bump iceberg-rust to the fork that keeps delete file read errors as sources ([#2196](https://github.com/lakekeeper/lakekeeper/issues/2196)) ([a1b0ee1](https://github.com/lakekeeper/lakekeeper/commit/a1b0ee1e2b6a9fbccf5725738614a7c85e79dd48))
* **deps:** bump iceberg-rust to the fork with delete file adds on rewrites ([#2192](https://github.com/lakekeeper/lakekeeper/issues/2192)) ([7d7714e](https://github.com/lakekeeper/lakekeeper/commit/7d7714e266127241451f2fc0df880f5de402da3d))
* **deps:** bump iceberg-rust to the fork with rewrite, reader and audit fixes ([#2182](https://github.com/lakekeeper/lakekeeper/issues/2182)) ([1fbcad8](https://github.com/lakekeeper/lakekeeper/commit/1fbcad8e98920383eca017d71fcbeba0b94d8885))
* **deps:** bump iceberg-rust to the fork with write.metadata.metrics.* and Java-style bound truncation ([#2197](https://github.com/lakekeeper/lakekeeper/issues/2197)) ([698be3e](https://github.com/lakekeeper/lakekeeper/commit/698be3e739a19ee3a2da9022d2f8baf92fc8a1a8))
* **deps:** bump zstd-sys and async-compression, ignore remaining zstd advisories ([#2188](https://github.com/lakekeeper/lakekeeper/issues/2188)) ([57a1bb2](https://github.com/lakekeeper/lakekeeper/commit/57a1bb2c921474cf989cc4b28c0ea77a0ed1b44f))
* **docs:** add 0.13.7 release notes ([#2133](https://github.com/lakekeeper/lakekeeper/issues/2133)) ([bb1e46d](https://github.com/lakekeeper/lakekeeper/commit/bb1e46dc2e6c1a204d726e1e0744cc7b1953aa1e))
* **docs:** add 0.14.1 release notes ([#2135](https://github.com/lakekeeper/lakekeeper/issues/2135)) ([3a8a278](https://github.com/lakekeeper/lakekeeper/commit/3a8a278625248b24707efe1c099afe86777da063))
* **docs:** add 0.14.2 and 0.13.8 release notes ([#2180](https://github.com/lakekeeper/lakekeeper/issues/2180)) ([b41de6a](https://github.com/lakekeeper/lakekeeper/commit/b41de6abed1a5dd85df24b82f1620a5e9502d143))
* **docs:** Enterprise Features for 0.15 ([#2236](https://github.com/lakekeeper/lakekeeper/issues/2236)) ([e3019d1](https://github.com/lakekeeper/lakekeeper/commit/e3019d13eae6c8b6eccbdf0bcefcacdb271a74be))
* **docs:** Sync documentation from lakekeeper plus ([#2089](https://github.com/lakekeeper/lakekeeper/issues/2089)) ([630e2d8](https://github.com/lakekeeper/lakekeeper/commit/630e2d85036c2a97db3b31800e2df33e2b4c9529))
* **docs:** Sync documentation from lakekeeper plus ([#2098](https://github.com/lakekeeper/lakekeeper/issues/2098)) ([18e3d98](https://github.com/lakekeeper/lakekeeper/commit/18e3d9896bf58db91e4e6f1c215b1b460a0031d9))
* **docs:** Sync documentation from lakekeeper plus ([#2101](https://github.com/lakekeeper/lakekeeper/issues/2101)) ([0901486](https://github.com/lakekeeper/lakekeeper/commit/09014869173aebc5eb0ccab16d0350324ff621d3))
* **docs:** Sync documentation from lakekeeper plus ([#2137](https://github.com/lakekeeper/lakekeeper/issues/2137)) ([d891fe1](https://github.com/lakekeeper/lakekeeper/commit/d891fe1c4a78537b3531e1d4abd98783385d57c3))
* **docs:** Sync documentation from lakekeeper plus ([#2152](https://github.com/lakekeeper/lakekeeper/issues/2152)) ([59b9d3b](https://github.com/lakekeeper/lakekeeper/commit/59b9d3b2671e4339e09b04dbf294aee9fc15b64d))
* **docs:** Sync documentation from lakekeeper plus ([#2181](https://github.com/lakekeeper/lakekeeper/issues/2181)) ([e727705](https://github.com/lakekeeper/lakekeeper/commit/e72770539c936f50351580c3e6968177be82eab4))
* fix release notes and checker alongside ([#2103](https://github.com/lakekeeper/lakekeeper/issues/2103)) ([adbf98c](https://github.com/lakekeeper/lakekeeper/commit/adbf98c11fc62178b092a23ad3541f51db71e533))
* follow Arc&lt;AType&gt; is ATypeArc rule ([#2106](https://github.com/lakekeeper/lakekeeper/issues/2106)) ([4e1fc70](https://github.com/lakekeeper/lakekeeper/commit/4e1fc70f04a7c87b176db7304a6c5a668a3ec371))
* name every shared arc alias the same way ([#2111](https://github.com/lakekeeper/lakekeeper/issues/2111)) ([6557e52](https://github.com/lakekeeper/lakekeeper/commit/6557e52a6ba3feac5846cdd2071b7d987933d806))
* **openapi:** sync rest-catalog spec with apache/iceberg main ([#2109](https://github.com/lakekeeper/lakekeeper/issues/2109)) ([f68542f](https://github.com/lakekeeper/lakekeeper/commit/f68542f071b088f9749c7e55e170c80cbc9eaf39))
* **postgres:** view schema rows no longer name the legacy schema column ([#2255](https://github.com/lakekeeper/lakekeeper/issues/2255)) ([8d5ff0a](https://github.com/lakekeeper/lakekeeper/commit/8d5ff0a4a6904aa6fa951367df441f091d2b2db8))
* release-please crate check, bounded DB dump, idp_ids docs ([#2100](https://github.com/lakekeeper/lakekeeper/issues/2100)) ([f9bf05f](https://github.com/lakekeeper/lakekeeper/commit/f9bf05fa96151198a9f606447aef740e25327253))
* **test-tasks:** pin that queue workers see the drain token ([#2204](https://github.com/lakekeeper/lakekeeper/issues/2204)) ([8e89771](https://github.com/lakekeeper/lakekeeper/commit/8e89771394eaa8de5efbc2dc03816720f31528d9))
* **tests:** keep the metadata file when the reply to COMMIT is lost ([#2211](https://github.com/lakekeeper/lakekeeper/issues/2211)) ([0a86441](https://github.com/lakekeeper/lakekeeper/commit/0a86441fc9472614d38bb247d159103594965d74))
* update quinn-proton to 0.11.19 (RUSTSEC-2026-0338 to -0342) ([#2112](https://github.com/lakekeeper/lakekeeper/issues/2112)) ([0adfe14](https://github.com/lakekeeper/lakekeeper/commit/0adfe14e59b71d46033f28a98ef18a52f5469055))
* use shared references in audit log ([#2105](https://github.com/lakekeeper/lakekeeper/issues/2105)) ([b146802](https://github.com/lakekeeper/lakekeeper/commit/b146802e09ceb4bb0d98b9557c863f6eb7003bdb))

## [0.14.0](https://github.com/lakekeeper/lakekeeper/compare/v0.13.1...v0.14.0) (2026-10-07)


### ⚠ BREAKING CHANGES

* **authn:** token roles and admission gates hold in every project ([#2071](https://github.com/lakekeeper/lakekeeper/issues/2071))
* **authz:** admission-gate roles hold in every project; custom gates pass a plain role set
* **openfga:** split granted from effective privileges in the OpenFGA model ([#2029](https://github.com/lakekeeper/lakekeeper/issues/2029))
* **admission:** attributable admission rejections ([#2020](https://github.com/lakekeeper/lakekeeper/issues/2020))
* **authn:** `LAKEKEEPER__OPENID_SCOPE` is a single word and requires `LAKEKEEPER__OPENID_PROVIDER_URI`; an empty value is not "no scope". An unknown key under `LAKEKEEPER__OPENID_PROVIDERS__<IDP_ID>__` aborts startup. A provider that enforces a scope or required claims requires `REQUIRE_CONNECTED_ON_STARTUP=true`, and Kubernetes authentication alongside one requires `KUBERNETES_AUTHENTICATION_AUDIENCE`. The scope is read from `scp` when `scope` carries none, and an array-shaped scope claim is accepted.
* **warehouse:** `update_storage_credential` is no longer accepted as an action in POST /management/v1/permissions/check. Callers batch-checking it now receive 400; use `update_storage`, which is what it resolved to. The OpenFGA relation can_update_storage_credential and the WarehouseAction request value modify_storage_credential are unchanged.

### Features

* Add move/rename namespace Management API endpoint ([#1950](https://github.com/lakekeeper/lakekeeper/issues/1950)) ([dae8676](https://github.com/lakekeeper/lakekeeper/commit/dae8676701a09d69a3e060affd923997371d694e))
* **admission:** attributable admission rejections ([#2020](https://github.com/lakekeeper/lakekeeper/issues/2020)) ([edbe86d](https://github.com/lakekeeper/lakekeeper/commit/edbe86db3d714b1363467c4a916bc3058a1d9ebc))
* **api:** expose the provider-managed role namespaces on ServerInfo ([#2006](https://github.com/lakekeeper/lakekeeper/issues/2006)) ([f891610](https://github.com/lakekeeper/lakekeeper/commit/f89161001fac97213a202c951f6fda100d3c8794))
* **audit:** audit log format versioning ([#1973](https://github.com/lakekeeper/lakekeeper/issues/1973)) ([5210a5d](https://github.com/lakekeeper/lakekeeper/commit/5210a5d561c7e4b40306c955b29c7538b52ea3ec))
* **audit:** record idempotent replays ([#1995](https://github.com/lakekeeper/lakekeeper/issues/1995)) ([1ced7b3](https://github.com/lakekeeper/lakekeeper/commit/1ced7b3b2ed2b724f38e347be47b51f087804ead))
* **audit:** record the caller's user agent on authorization events ([#1962](https://github.com/lakekeeper/lakekeeper/issues/1962)) ([f1551bd](https://github.com/lakekeeper/lakekeeper/commit/f1551bd6e6132718123569bada8191a7af0403fc))
* **authn:** configurable display name for OIDC tokens without a name claim ([#1939](https://github.com/lakekeeper/lakekeeper/issues/1939)) ([74fb873](https://github.com/lakekeeper/lakekeeper/commit/74fb8735ca435fcf8f4676a91872246839e9f4d7))
* **authn:** configurable Kubernetes subject source (uid or username) ([#1899](https://github.com/lakekeeper/lakekeeper/issues/1899)) ([6a855b1](https://github.com/lakekeeper/lakekeeper/commit/6a855b15207d5c4955ebb7aca45b4734074cefe5))
* **authn:** gate admission on required token claims ([#2001](https://github.com/lakekeeper/lakekeeper/issues/2001)) ([619b49e](https://github.com/lakekeeper/lakekeeper/commit/619b49e39384e25b24ae55ffa28e573eef1ada4f))
* **authn:** token roles and admission gates hold in every project ([#2071](https://github.com/lakekeeper/lakekeeper/issues/2071)) ([8cf9597](https://github.com/lakekeeper/lakekeeper/commit/8cf959764b93682a84d3d056b75ccd7961f1b208))
* **authz-openfga:** make manage_tags and tag_creator assignable and grantable ([#1944](https://github.com/lakekeeper/lakekeeper/issues/1944)) ([fded249](https://github.com/lakekeeper/lakekeeper/commit/fded2494325d6dc11b1c54fd3a6a35a50f319c04))
* **authz:** add dry-run to the subtree grant scope and validate its principal ([#2035](https://github.com/lakekeeper/lakekeeper/issues/2035)) ([0648c99](https://github.com/lakekeeper/lakekeeper/commit/0648c99789dbaf42c23a45753f53f67db38fddd2))
* **authz:** admission-gate roles hold in every project; custom gates pass a plain role set ([3742530](https://github.com/lakekeeper/lakekeeper/commit/3742530db930f389f4f26321e47986eafd3c53fb))
* **authz:** authorize tabular moves at both ends; harden credential and admin paths ([#2095](https://github.com/lakekeeper/lakekeeper/issues/2095)) ([a119392](https://github.com/lakekeeper/lakekeeper/commit/a1193927c03eb333ce4b427c5739b1d843adf459))
* **authz:** break-glass signal, system-role guard, revoke authority ([#1991](https://github.com/lakekeeper/lakekeeper/issues/1991)) ([297a789](https://github.com/lakekeeper/lakekeeper/commit/297a7896615a2d759a6defaaa43e4f75a7ae5615))
* **authz:** carry target refs and update kinds in table commit action ([#1901](https://github.com/lakekeeper/lakekeeper/issues/1901)) ([6a43515](https://github.com/lakekeeper/lakekeeper/commit/6a435157ad5baad3a3ee3ae8af03f31459cef340))
* **authz:** describe subtree grant requests to the authorizer ([#2026](https://github.com/lakekeeper/lakekeeper/issues/2026)) ([687b4f4](https://github.com/lakekeeper/lakekeeper/commit/687b4f4df112c92b9ab5bc5344db64d15b8eace7))
* **authz:** describe which privileges a subtree grant request reaches ([#2030](https://github.com/lakekeeper/lakekeeper/issues/2030)) ([3b69a2f](https://github.com/lakekeeper/lakekeeper/commit/3b69a2f51726a8b6cb79bc3ecce1017e96cafb76))
* **authz:** let an authorizer decide the project list per project, checking `IncludeInList` ([3742530](https://github.com/lakekeeper/lakekeeper/commit/3742530db930f389f4f26321e47986eafd3c53fb))
* **authz:** let authorizers report internal errors as HTTP 500 ([#2077](https://github.com/lakekeeper/lakekeeper/issues/2077)) ([f77be9d](https://github.com/lakekeeper/lakekeeper/commit/f77be9db80e7e93c0637264f2e2804418424a522))
* **authz:** record system-authority provenance in audit events ([#1912](https://github.com/lakekeeper/lakekeeper/issues/1912)) ([4cc77d3](https://github.com/lakekeeper/lakekeeper/commit/4cc77d3bf2a61d6693a22181baa6a92ee7ff0ab5))
* **authz:** reject role writes in provider-managed namespaces ([#1891](https://github.com/lakekeeper/lakekeeper/issues/1891)) ([34dea96](https://github.com/lakekeeper/lakekeeper/commit/34dea9651fa526a1bc0aeb8fde05fbc70a49c394))
* **authz:** report determined-by in batch-check results ([#2007](https://github.com/lakekeeper/lakekeeper/issues/2007)) ([b328e58](https://github.com/lakekeeper/lakekeeper/commit/b328e5822fcae7ddce662069bba25186a3f7c7b0))
* **catalog:** advertise scan-planning-mode on table responses ([#1986](https://github.com/lakekeeper/lakekeeper/issues/1986)) ([04ee383](https://github.com/lakekeeper/lakekeeper/commit/04ee3833d339e90db29d9137c87d4536f45f329f))
* **catalog:** bound the client-supplied referenced-by chain ([#1980](https://github.com/lakekeeper/lakekeeper/issues/1980)) ([90892e9](https://github.com/lakekeeper/lakekeeper/commit/90892e9cc1b515826fe07d2e2797a5620ec3e613))
* **catalog:** decide header-less catalog requests in the project of the warehouse they address ([3742530](https://github.com/lakekeeper/lakekeeper/commit/3742530db930f389f4f26321e47986eafd3c53fb))
* **config:** make the default project id configurable via LAKEKEEPER__DEFAULT_PROJECT_ID ([#1930](https://github.com/lakekeeper/lakekeeper/issues/1930)) ([4374e3a](https://github.com/lakekeeper/lakekeeper/commit/4374e3a927209d2b67de093080010f39aef099c3))
* Contract Verification at Create Time ([#2015](https://github.com/lakekeeper/lakekeeper/issues/2015)) ([f03ea3f](https://github.com/lakekeeper/lakekeeper/commit/f03ea3f57d9aa6d2148ae83340443b78c71af533))
* **docs:** make the docs site crawlable by search engines and agents ([#1970](https://github.com/lakekeeper/lakekeeper/issues/1970)) ([ca73508](https://github.com/lakekeeper/lakekeeper/commit/ca73508579cb6b8d895757655897038cd6f91f81))
* **docs:** Production tab, Lakekeeper+ positioning, and GoatCounter ([#1965](https://github.com/lakekeeper/lakekeeper/issues/1965)) ([508c0c8](https://github.com/lakekeeper/lakekeeper/commit/508c0c8cdeb83377e17bbe01d059391293b24f37))
* Governance Tags ([#1914](https://github.com/lakekeeper/lakekeeper/issues/1914)) ([ae735c5](https://github.com/lakekeeper/lakekeeper/commit/ae735c5aca4492662391cc997902a31dbfcb0a1c))
* Grants - manage permissions as data under any authorizer ([#1945](https://github.com/lakekeeper/lakekeeper/issues/1945)) ([869e3ba](https://github.com/lakekeeper/lakekeeper/commit/869e3ba7de9d33eab00b0ceb066ecba79cb33948))
* **grants:** list and revoke grants across a namespace or warehouse subtree ([#2008](https://github.com/lakekeeper/lakekeeper/issues/2008)) ([732a8cf](https://github.com/lakekeeper/lakekeeper/commit/732a8cf7eb99551259ba2782143b0852358c5aaa))
* **grants:** pass the grantee to grant-authority checks ([#1953](https://github.com/lakekeeper/lakekeeper/issues/1953)) ([65b0d74](https://github.com/lakekeeper/lakekeeper/commit/65b0d746720036f9eb561f8938fa55a5455c9d4f))
* **grants:** record ownership when a resource is created ([#1957](https://github.com/lakekeeper/lakekeeper/issues/1957)) ([1ff87b0](https://github.com/lakekeeper/lakekeeper/commit/1ff87b068f53bf17315c426366b63a76d331664b))
* **grants:** server grants go to users; project-wide grant listing has its own action ([#2085](https://github.com/lakekeeper/lakekeeper/issues/2085)) ([d04d1f6](https://github.com/lakekeeper/lakekeeper/commit/d04d1f6de94ba35b236f7681bb8d58546989313b))
* **io:** bridge LakekeeperStorage to the object_store API ([#2064](https://github.com/lakekeeper/lakekeeper/issues/2064)) ([b1bb4f8](https://github.com/lakekeeper/lakekeeper/commit/b1bb4f86d34a46946f345ef8e34c810c9d49e6ea))
* **io:** return object metadata from LakekeeperStorage::read ([#2070](https://github.com/lakekeeper/lakekeeper/issues/2070)) ([d634444](https://github.com/lakekeeper/lakekeeper/commit/d634444cd30bdef7026ac9e5f64d429763505190))
* **metrics:** time admission gates and share cache metrics with pluggable implementations ([#1949](https://github.com/lakekeeper/lakekeeper/issues/1949)) ([0df819a](https://github.com/lakekeeper/lakekeeper/commit/0df819a104af7d766d0e9c7e1c31df8a352c528c))
* **openfga:** split granted from effective privileges in the OpenFGA model ([#2029](https://github.com/lakekeeper/lakekeeper/issues/2029)) ([6991402](https://github.com/lakekeeper/lakekeeper/commit/6991402c543c176f5eefd2bca8428a2e3f44a0ae))
* **performance:** index the location-collision and namespace lookups ([#2005](https://github.com/lakekeeper/lakekeeper/issues/2005)) ([c086be8](https://github.com/lakekeeper/lakekeeper/commit/c086be86d22758ad8e9cde71ccc79465dff0a6c7))
* post-logout redirect env vars + static-asset cache headers ([#1890](https://github.com/lakekeeper/lakekeeper/issues/1890)) ([b85e853](https://github.com/lakekeeper/lakekeeper/commit/b85e853871ffdcbd49e5417e5c21da45773ee665))
* **postgres:** place Lakekeeper tables in a configurable schema ([#1926](https://github.com/lakekeeper/lakekeeper/issues/1926)) ([98ac6c5](https://github.com/lakekeeper/lakekeeper/commit/98ac6c5f9092455f4061e41f75356d7cf6b95226))
* raise default max request body size to 32 MB ([#1974](https://github.com/lakekeeper/lakekeeper/issues/1974)) ([315fa18](https://github.com/lakekeeper/lakekeeper/commit/315fa18802d2b0729e10240a097557901406a5fc))
* **roles:** lakekeeper-only role management and deletable provider roles ([#2057](https://github.com/lakekeeper/lakekeeper/issues/2057)) ([71d58f9](https://github.com/lakekeeper/lakekeeper/commit/71d58f9fa344b32768d0fb3203375f3b52fea295))
* **roles:** read a role's transitive ancestors through a cache ([#1972](https://github.com/lakekeeper/lakekeeper/issues/1972)) ([33b68b2](https://github.com/lakekeeper/lakekeeper/commit/33b68b2eb525a4817dfa371231141281380e885a))
* **serve:** add serve_http_api toggle and headless worker mode ([#2065](https://github.com/lakekeeper/lakekeeper/issues/2065)) ([e3342f5](https://github.com/lakekeeper/lakekeeper/commit/e3342f571587110c5d1f5e3d34d6b8ad25f759e7))
* **signer:** serve the spec's per-table sign route and advertise it  ([#1961](https://github.com/lakekeeper/lakekeeper/issues/1961)) ([eb54390](https://github.com/lakekeeper/lakekeeper/commit/eb5439087e1ba8eb51cd40f34ccc7212136b52bd))
* **storage:** add `storage-service` to the STACKIT profile to select the data platform storage ([#2045](https://github.com/lakekeeper/lakekeeper/issues/2045)) ([64c6430](https://github.com/lakekeeper/lakekeeper/commit/64c64300fc6cd87562b4405d43019dd91228e97f))
* **storage:** add Alibaba Cloud OSS credential and storage support ([#1894](https://github.com/lakekeeper/lakekeeper/issues/1894)) ([45b94b4](https://github.com/lakekeeper/lakekeeper/commit/45b94b417b522d09bd3e77bbf17673ff76837b01))
* **storage:** dedicated STACKIT Object Storage profile ([#1978](https://github.com/lakekeeper/lakekeeper/issues/1978)) ([706d9e8](https://github.com/lakekeeper/lakekeeper/commit/706d9e89c7ae286a047a598537a48f3d250811c3))
* **storage:** enable S3 request signing for Generic Tables ([#1910](https://github.com/lakekeeper/lakekeeper/issues/1910)) ([584dae8](https://github.com/lakekeeper/lakekeeper/commit/584dae8630c3726dd106d3d1ec4272af4b6e181c))
* **storage:** normalized first-class column store for table & view schemas ([#1897](https://github.com/lakekeeper/lakekeeper/issues/1897)) ([54595da](https://github.com/lakekeeper/lakekeeper/commit/54595da790291f07455be6ccc5541d77dcbf1f08))
* **storage:** warn when a STACKIT bucket is open to other credentials groups ([#2050](https://github.com/lakekeeper/lakekeeper/issues/2050)) ([1df6075](https://github.com/lakekeeper/lakekeeper/commit/1df6075f043e0b28c423e5457fb7ba63e81a625e))
* **storage:** warn when the bucket's CORS policy blocks the Lakekeeper UI ([#2049](https://github.com/lakekeeper/lakekeeper/issues/2049)) ([2e286fb](https://github.com/lakekeeper/lakekeeper/commit/2e286fbc39cac231f53d1a946418239d7d32fcd7))
* support AWS partitions in S3 policies ([#1928](https://github.com/lakekeeper/lakekeeper/issues/1928)) ([9b08b97](https://github.com/lakekeeper/lakekeeper/commit/9b08b977feec243f027970a2d67b5ef67a37360e))
* **tags:** add column-tags collection endpoint for a table ([#1951](https://github.com/lakekeeper/lakekeeper/issues/1951)) ([6c78c01](https://github.com/lakekeeper/lakekeeper/commit/6c78c01b7265078a46c48907d161c5ba3f8c756c))
* **tags:** read the direct tags of a whole containment chain in one query ([#2056](https://github.com/lakekeeper/lakekeeper/issues/2056)) ([edf3c5a](https://github.com/lakekeeper/lakekeeper/commit/edf3c5aefc3d5ec60b0fa02823c5c14457584ebe))
* **tags:** reverse-lookup filters, dedicated read permission & per-tag grant API ([#1921](https://github.com/lakekeeper/lakekeeper/issues/1921)) ([69a86c0](https://github.com/lakekeeper/lakekeeper/commit/69a86c00d015aa478aa88b0631e5e0d07158bce7))
* **tasks:** rename tabular_expiration queue to soft_deletion ([#1881](https://github.com/lakekeeper/lakekeeper/issues/1881)) ([cf64892](https://github.com/lakekeeper/lakekeeper/commit/cf6489295a4b129057363296cb6dbb17c8ebcae7))
* **ui:** bump console to v0.26.0 ([#2094](https://github.com/lakekeeper/lakekeeper/issues/2094)) ([2e8414e](https://github.com/lakekeeper/lakekeeper/commit/2e8414e02ebd4a02828f39909357bae7397896eb))
* user email(s) and role source_id(s) in audit logs ([#2091](https://github.com/lakekeeper/lakekeeper/issues/2091)) ([19e862a](https://github.com/lakekeeper/lakekeeper/commit/19e862ab8d387dd9128b2882c017c942897d97e7))
* **warehouse:** accept a caller-supplied warehouse id on create ([#1983](https://github.com/lakekeeper/lakekeeper/issues/1983)) ([5846739](https://github.com/lakekeeper/lakekeeper/commit/58467395be9c654d99786702cc405d4a50ff8af2))
* **warehouse:** validate storage configuration endpoints ([#1936](https://github.com/lakekeeper/lakekeeper/issues/1936)) ([eb20d7b](https://github.com/lakekeeper/lakekeeper/commit/eb20d7b7018a779ba2754e9525fcbe499f21b403))


### Bug Fixes

* **alloc:** allow clippy::unused_async on the non-Linux allocator stub ([#1998](https://github.com/lakekeeper/lakekeeper/issues/1998)) ([e84c1a1](https://github.com/lakekeeper/lakekeeper/commit/e84c1a1834be5a65fe6f78293b38e14b0476c5f1))
* **api:** mark responses private and vary on the request identity ([#1947](https://github.com/lakekeeper/lakekeeper/issues/1947)) ([a29a1b5](https://github.com/lakekeeper/lakekeeper/commit/a29a1b559343181fadc48dc1ffbf7025aee973cb))
* **authz:** decide a DEFINER chain caller first ([#2092](https://github.com/lakekeeper/lakekeeper/issues/2092)) ([6482104](https://github.com/lakekeeper/lakekeeper/commit/64821047d10cd6fa37699ed46c2efc69fa1e3088))
* **authz:** emit authorization events before applying assignment writes ([#1924](https://github.com/lakekeeper/lakekeeper/issues/1924)) ([cd153f8](https://github.com/lakekeeper/lakekeeper/commit/cd153f8b2f0549943568f99c1175d3e0f5bd674f))
* **authz:** emit authorization events before role and tag writes ([#1934](https://github.com/lakekeeper/lakekeeper/issues/1934)) ([98b905f](https://github.com/lakekeeper/lakekeeper/commit/98b905fd68ff43000be17870847a7a49151c9cce))
* **authz:** re-point a tabular's OpenFGA parent on cross-namespace rename ([#2013](https://github.com/lakekeeper/lakekeeper/issues/2013)) ([7b9d5be](https://github.com/lakekeeper/lakekeeper/commit/7b9d5becc4493859554b84ca5df579a6f2b1dfa4))
* **authz:** stop evaluating discarded Select on target view load ([#1886](https://github.com/lakekeeper/lakekeeper/issues/1886)) ([f6b7a2d](https://github.com/lakekeeper/lakekeeper/commit/f6b7a2df899bbb2c4f8e1e5f309c7fb9158ad1cb))
* **catalog:** advertise idempotency-key-lifetime as a top-level field ([#1952](https://github.com/lakekeeper/lakekeeper/issues/1952)) ([15bf6c8](https://github.com/lakekeeper/lakekeeper/commit/15bf6c880619887615dece63a48f44b0c7f3848e))
* **catalog:** authorize list pages without holding a read connection ([#2058](https://github.com/lakekeeper/lakekeeper/issues/2058)) ([f17759c](https://github.com/lakekeeper/lakekeeper/commit/f17759c711f5a30e55e30fd4958b18118a1449e6))
* **catalog:** drop namespaces regardless of foreign-key trigger order ([#2062](https://github.com/lakekeeper/lakekeeper/issues/2062)) ([d008e08](https://github.com/lakekeeper/lakekeeper/commit/d008e085955d8dacd502837d3584999368cbc61d))
* **catalog:** enforce the format-version policy on registerTable ([#1954](https://github.com/lakekeeper/lakekeeper/issues/1954)) ([e789f8e](https://github.com/lakekeeper/lakekeeper/commit/e789f8e6c1e635ae67cf13ed7d0378d4f7e50ae5))
* **catalog:** key table ETags on the full response shape ([#1946](https://github.com/lakekeeper/lakekeeper/issues/1946)) ([6e310eb](https://github.com/lakekeeper/lakekeeper/commit/6e310eba17c66ef3ceec3765dd94f4f24317aa71))
* **catalog:** match a conditional load against the bare ETag ([#1989](https://github.com/lakekeeper/lakekeeper/issues/1989)) ([5521806](https://github.com/lakekeeper/lakekeeper/commit/552180612af4463150d94e205f3f866b9409dfbd))
* **catalog:** parse data-access as a list, don't panic on non-ASCII ([#1948](https://github.com/lakekeeper/lakekeeper/issues/1948)) ([55f8d32](https://github.com/lakekeeper/lakekeeper/commit/55f8d3274ec7f10de26905e8c07f12cf2e407471))
* **catalog:** return 409, not 404, when a rename target is taken ([#1955](https://github.com/lakekeeper/lakekeeper/issues/1955)) ([dcdda48](https://github.com/lakekeeper/lakekeeper/commit/dcdda487e8e93951a60f7a2afb4984ba614ccc1e))
* **catalog:** scope table ETags to the warehouse ([#1966](https://github.com/lakekeeper/lakekeeper/issues/1966)) ([b400bcd](https://github.com/lakekeeper/lakekeeper/commit/b400bcda9a01b5ba88b618e6e6d54c5625c8f914))
* **ci:** unmask and harden kube-auth username subject-source test ([#1905](https://github.com/lakekeeper/lakekeeper/issues/1905)) ([3629ce5](https://github.com/lakekeeper/lakekeeper/commit/3629ce5506669193eac8f320bd2174f5c338f92d))
* clean up empty namespace folders on storage after drop ([#1858](https://github.com/lakekeeper/lakekeeper/issues/1858)) ([9fa8546](https://github.com/lakekeeper/lakekeeper/commit/9fa854646e0019e538946443306b06443d2a1991))
* Contract validation - Use unmodified request ([#2042](https://github.com/lakekeeper/lakekeeper/issues/2042)) ([f056b65](https://github.com/lakekeeper/lakekeeper/commit/f056b6535877d0bc6a55fe233470ca9846954266))
* **deps:** bump quick-xml to 0.41 (RUSTSEC-2026-0194/0195) ([#1885](https://github.com/lakekeeper/lakekeeper/issues/1885)) ([00745c7](https://github.com/lakekeeper/lakekeeper/commit/00745c714a6a208726367b179595a22456aee729))
* **deps:** bump rustls to 0.23.45 for RUSTSEC-2026-0285 ([#2021](https://github.com/lakekeeper/lakekeeper/issues/2021)) ([2449069](https://github.com/lakekeeper/lakekeeper/commit/2449069efdb1009268806256410aa64919c976f6))
* **docs:** correct Kubernetes user identity format ([385d0b5](https://github.com/lakekeeper/lakekeeper/commit/385d0b5d80f2844ca4e320030b8d5cbe6e187311))
* **docs:** index only the latest version in the site search ([#1967](https://github.com/lakekeeper/lakekeeper/issues/1967)) ([b162f83](https://github.com/lakekeeper/lakekeeper/commit/b162f835bd1dad83b7156a96fdd542319a0e8ceb))
* **docs:** refresh Lakekeeper architecture overview image ([#1968](https://github.com/lakekeeper/lakekeeper/issues/1968)) ([26e45dd](https://github.com/lakekeeper/lakekeeper/commit/26e45dd723fccd0c5fd072fc57e281a1e69c53c2))
* **gcs:** accept bucket names with underscores ([#2080](https://github.com/lakekeeper/lakekeeper/issues/2080)) ([ef0a469](https://github.com/lakekeeper/lakekeeper/commit/ef0a469770b045c517f0b6c0b1a59c26a0711298))
* **gcs:** accept long dotted bucket names ([#2081](https://github.com/lakekeeper/lakekeeper/issues/2081)) ([e0ce95c](https://github.com/lakekeeper/lakekeeper/commit/e0ce95cb5bdc53d4f37dd10b80610eb434a37777))
* **idempotency:** collapse the replay check to a single variant ([#1981](https://github.com/lakekeeper/lakekeeper/issues/1981)) ([d353e4d](https://github.com/lakekeeper/lakekeeper/commit/d353e4d547f95d3359da3f90cd875df38406e222))
* **idempotency:** scope keys to one operation, and fix two replay holes ([#1959](https://github.com/lakekeeper/lakekeeper/issues/1959)) ([090ac19](https://github.com/lakekeeper/lakekeeper/commit/090ac19490b2e8c2f2841b75f3df9c5bc46588ad))
* Improve query performance for list_tabular ([#1958](https://github.com/lakekeeper/lakekeeper/issues/1958)) ([111ec32](https://github.com/lakekeeper/lakekeeper/commit/111ec32c3336d9d1d85919655febf1bf520a0e50))
* **io:** connection reuse, connect timeouts and batch-delete memory ([#2022](https://github.com/lakekeeper/lakekeeper/issues/2022)) ([cb48791](https://github.com/lakekeeper/lakekeeper/commit/cb487918140756dbd787dd312226fa9e498953d3))
* limit connection lifetimes ([#1990](https://github.com/lakekeeper/lakekeeper/issues/1990)) ([8a54580](https://github.com/lakekeeper/lakekeeper/commit/8a545805edc26be458464d84f14718a0a25758f3))
* **opa-bridge:** short TTL for unusable warehouse config responses ([#2052](https://github.com/lakekeeper/lakekeeper/issues/2052)) ([579a0a1](https://github.com/lakekeeper/lakekeeper/commit/579a0a114a84cb864dbbd47cf09a54fcf6838888))
* **openfga:** return 403 for denied permission-API actions ([#2087](https://github.com/lakekeeper/lakekeeper/issues/2087)) ([6a0edd4](https://github.com/lakekeeper/lakekeeper/commit/6a0edd4aea2235a9311addc4c80db75f23437e6e))
* Revert "Add "negative test" for current behaviour of List warehoused" ([#1932](https://github.com/lakekeeper/lakekeeper/issues/1932)) ([64dc4ba](https://github.com/lakekeeper/lakekeeper/commit/64dc4ba88bd4e6f340c8d2fb5355314e6c5736a1))
* **roles:** cached role assignments and role members follow commit order ([1b96085](https://github.com/lakekeeper/lakekeeper/commit/1b96085c558e0d36591176c797c62446baa3b253))
* **roles:** commit outside the entry lock, drop role-members cache ([#2072](https://github.com/lakekeeper/lakekeeper/issues/2072)) ([5b867f9](https://github.com/lakekeeper/lakekeeper/commit/5b867f950e12080b5d20a6a2bac617f81ffa4542))
* **s3-signer, tables:** confine signed requests and metadata deletes to the table location ([a94690b](https://github.com/lakekeeper/lakekeeper/commit/a94690b6e43cea4e650de0cd37ecb6a9c054fa63))
* **s3:** don't vend a credential-less `storage-credentials` entry ([#1923](https://github.com/lakekeeper/lakekeeper/issues/1923)) ([d066773](https://github.com/lakekeeper/lakekeeper/commit/d06677398f5c5dbdc37fab7570dfed16d5426b18)), closes [#1920](https://github.com/lakekeeper/lakekeeper/issues/1920)
* **s3:** sign ListObjectsV2 for prefixes inside a table location ([#1925](https://github.com/lakekeeper/lakekeeper/issues/1925)) ([9eaf475](https://github.com/lakekeeper/lakekeeper/commit/9eaf475bce4f900a7fe08a1fd5efeb3a7927431b))
* **s3:** vended-credential validation write names the warehouse KMS key ([#2036](https://github.com/lakekeeper/lakekeeper/issues/2036)) ([079bf2b](https://github.com/lakekeeper/lakekeeper/commit/079bf2b31fa4d3796d812fcdf0fe636c7c1ddd54))
* **storage:** bound storage validation by the request time limit ([#2047](https://github.com/lakekeeper/lakekeeper/issues/2047)) ([da95a2b](https://github.com/lakekeeper/lakekeeper/commit/da95a2ba34b0ec518ae89630881bc6b063f44866))
* **storage:** check ADLS CORS for LoQE, skip the CORS check without vended credentials ([#2061](https://github.com/lakekeeper/lakekeeper/issues/2061)) ([20bb130](https://github.com/lakekeeper/lakekeeper/commit/20bb130fdba91515fa5f80d6c82128ab9c24a80a))
* **storage:** explain OneLake's 401 for vended SAS tokens ([#2059](https://github.com/lakekeeper/lakekeeper/issues/2059)) ([9d3f157](https://github.com/lakekeeper/lakekeeper/commit/9d3f157da891e6173be11759949d1c8bd7a671c7))
* **storage:** make STS failures readable and explain STACKIT's ([#2055](https://github.com/lakekeeper/lakekeeper/issues/2055)) ([1720a19](https://github.com/lakekeeper/lakekeeper/commit/1720a194a3273d8b668b551318617ab87fa21e0f))
* store namespace path prefixes with the parent's casing ([#1977](https://github.com/lakekeeper/lakekeeper/issues/1977)) ([2c98b44](https://github.com/lakekeeper/lakekeeper/commit/2c98b44d1b88ec51fa416add51bb2d7130c95144))
* **tables:** refuse deprecated data-path table properties ([#2044](https://github.com/lakekeeper/lakekeeper/issues/2044)) ([b771dbf](https://github.com/lakekeeper/lakekeeper/commit/b771dbfbf1571e662b0e6081e4966e4065af586f))
* **tests:** pull the legacy-md5 MinIO image from bitnamilegacy ([#2046](https://github.com/lakekeeper/lakekeeper/issues/2046)) ([9e77224](https://github.com/lakekeeper/lakekeeper/commit/9e772246545ddb267497d5542b0e0b802ce4e9cf))
* **ui:** bump console to v0.25.1, neutral storage validation titles ([#2082](https://github.com/lakekeeper/lakekeeper/issues/2082)) ([9172394](https://github.com/lakekeeper/lakekeeper/commit/9172394bdcd775072b92dfab5219158d28a7972a))
* Updated h2 to 0.4.16, addressing RUSTSEC-2026-0258 ([#1975](https://github.com/lakekeeper/lakekeeper/issues/1975)) ([a4b0c41](https://github.com/lakekeeper/lakekeeper/commit/a4b0c41ed04746bd0553c34459470664129870c5))
* **warehouse:** delete the storage credential when a warehouse is deleted ([#1985](https://github.com/lakekeeper/lakekeeper/issues/1985)) ([ac2c9bc](https://github.com/lakekeeper/lakekeeper/commit/ac2c9bcea4964419528894dfcb16a97c526f069d))


### Documentation

* add top-level CONTRIBUTING.md ([#2054](https://github.com/lakekeeper/lakekeeper/issues/2054)) ([f45f983](https://github.com/lakekeeper/lakekeeper/commit/f45f9839ca5dd4b4a7aeabfd2337047d54ef94be))
* **authz:** document break-glass for Cedar ([64440e7](https://github.com/lakekeeper/lakekeeper/commit/64440e7dbf706e292a69ce5e11098f3abdd0cdf2))
* **authz:** document that role attributes hold one project's roles ([5ee666d](https://github.com/lakekeeper/lakekeeper/commit/5ee666d1974a78e02f23d7091babd2a14fda6819))
* **authz:** role membership needs manage_grants under Cedar's predefined policies ([17cedd3](https://github.com/lakekeeper/lakekeeper/commit/17cedd367264026ca8900ea03065c63ce375f98b))
* **cedar:** document server scope for Lakekeeper Plus ([#2076](https://github.com/lakekeeper/lakekeeper/issues/2076)) ([2f132b3](https://github.com/lakekeeper/lakekeeper/commit/2f132b307e5b8f25b7aff7a0321abcad3142b6e8))
* **cedar:** predefined policies per privilege, read_grants and role administration ([4e7755a](https://github.com/lakekeeper/lakekeeper/commit/4e7755af6e2c48bb8f9d410c14653922d9fb8302))
* describe other-user lookups, the shared directory cache and the server-action check per mode ([#2086](https://github.com/lakekeeper/lakekeeper/issues/2086)) ([05e6171](https://github.com/lakekeeper/lakekeeper/commit/05e6171e3852c5307575af25ecb7617f56af1783))
* document the console storage-provider rail settings ([#2027](https://github.com/lakekeeper/lakekeeper/issues/2027)) ([2b7971b](https://github.com/lakekeeper/lakekeeper/commit/2b7971b4f91f8cfac22c424ddc88b49d929c6089))
* document the UI support-menu links ([#2067](https://github.com/lakekeeper/lakekeeper/issues/2067)) ([9ddc4b6](https://github.com/lakekeeper/lakekeeper/commit/9ddc4b689e00b124a2578fb81bf4ead5dfb2e9e8))
* **examples:** governed agent memory and skills ([#2032](https://github.com/lakekeeper/lakekeeper/issues/2032)) ([235a0a7](https://github.com/lakekeeper/lakekeeper/commit/235a0a7dc2a57adc6ebfb2a995f50b1328d5e140))
* **examples:** governed multimodal medallion (agentic-medallion) + minimal in-browser LoQE ([#1916](https://github.com/lakekeeper/lakekeeper/issues/1916)) ([f9b6898](https://github.com/lakekeeper/lakekeeper/commit/f9b68984f31670ea369ec05a317f7561120820d6))
* **generic-tables:** document client auth strategies and storage backends ([bbc4d2d](https://github.com/lakekeeper/lakekeeper/commit/bbc4d2d584d89b475f659f96d4a6780c3bceb97d))
* **monitoring:** document label values in a table of their own ([68fb427](https://github.com/lakekeeper/lakekeeper/commit/68fb427ee215ae3fbee86645b3dcba0957601022))
* **monitoring:** document the enforce gate's decision counters ([70a82d1](https://github.com/lakekeeper/lakekeeper/commit/70a82d1b6eaa2ce0397ec5be73fe45f2cb221e97))
* **readme:** strengthen governance positioning and fix status tables ([#1919](https://github.com/lakekeeper/lakekeeper/issues/1919)) ([0a43a8c](https://github.com/lakekeeper/lakekeeper/commit/0a43a8cbe64e4564634431076ca07a7aca3dc1b0))
* **release-notes:** add email subscribe form for release announcements ([bbc4d2d](https://github.com/lakekeeper/lakekeeper/commit/bbc4d2d584d89b475f659f96d4a6780c3bceb97d))
* **roles:** document provider-managed roles ([#1987](https://github.com/lakekeeper/lakekeeper/issues/1987)) ([d206ddd](https://github.com/lakekeeper/lakekeeper/commit/d206dddcebcba9c92b5a0bca052b8713b6af46ee))
* **storage:** note that bucket-policy validation needs s3:GetBucketPolicy ([297c6f6](https://github.com/lakekeeper/lakekeeper/commit/297c6f617a3f227b971d7a5008c2c4f7e61dcb3f))
* **storage:** split the storage page into one page per storage type ([#2060](https://github.com/lakekeeper/lakekeeper/issues/2060)) ([6477d54](https://github.com/lakekeeper/lakekeeper/commit/6477d54272c4a45a50eefc198f6e64e262f8f5a1))
* ui branding ([#1883](https://github.com/lakekeeper/lakekeeper/issues/1883)) ([3e7e6d2](https://github.com/lakekeeper/lakekeeper/commit/3e7e6d2a8ea2f7c53694594a659f47ace8c8ecad))


### Miscellaneous Chores

* **ci-onelake:** fix the OneLake Rust job and resume only once the image is built ([2d36e28](https://github.com/lakekeeper/lakekeeper/commit/2d36e2870776910baf91cb7a288429a249f19563))
* **ci-onelake:** run the live OneLake suites nightly ([#2039](https://github.com/lakekeeper/lakekeeper/issues/2039)) ([a6e807c](https://github.com/lakekeeper/lakekeeper/commit/a6e807ca8856e4d4339a0a26038fea9c77ab1702))
* common rules for markdown editing ([#1940](https://github.com/lakekeeper/lakekeeper/issues/1940)) ([2e0a773](https://github.com/lakekeeper/lakekeeper/commit/2e0a773782e96c16e5d890c3bd1eb540ee3626cc))
* **deps:** bump crossbeam-epoch to fix RUSTSEC-2026-0204 ([#1895](https://github.com/lakekeeper/lakekeeper/issues/1895)) ([0974828](https://github.com/lakekeeper/lakekeeper/commit/0974828ba7df3f1cbe42336e5db9e1ed0e0feab6))
* **deps:** bump iceberg to lakekeeper-main-2026-08-26 ([#1994](https://github.com/lakekeeper/lakekeeper/issues/1994)) ([c0c66f7](https://github.com/lakekeeper/lakekeeper/commit/c0c66f705f0e026419ade5d6fd96af112ad2846a))
* **deps:** bump iceberg-rust to the 2026-09-29 snapshot ([#2063](https://github.com/lakekeeper/lakekeeper/issues/2063)) ([b808cd9](https://github.com/lakekeeper/lakekeeper/commit/b808cd99cc76573272a0ede6b940f183d149ff8d))
* **deps:** bump torch from 2.3.1 to 2.12.1+cpu in /examples/agentic-medallion ([#1979](https://github.com/lakekeeper/lakekeeper/issues/1979)) ([bd177bc](https://github.com/lakekeeper/lakekeeper/commit/bd177bcdd91f4ffe47cc71caeb60d82a58443372))
* **deps:** update rust crate xxhash-rust to v0.8.16 [security] ([#2083](https://github.com/lakekeeper/lakekeeper/issues/2083)) ([89693a3](https://github.com/lakekeeper/lakekeeper/commit/89693a321a7956deaea2c30c8661707fc389e1fe))
* **docs:** 0.14 Release Notes ([5e99fdf](https://github.com/lakekeeper/lakekeeper/commit/5e99fdf9ae3514b9f19556e49eca38c612cd3693))
* **docs:** Add 0.13.1 release notes ([382d951](https://github.com/lakekeeper/lakekeeper/commit/382d951db43a51e20f66da395e5f674b5e4d55cf))
* **docs:** Add 0.13.3 and 0.13.4 release notes ([#2016](https://github.com/lakekeeper/lakekeeper/issues/2016)) ([a4ea43a](https://github.com/lakekeeper/lakekeeper/commit/a4ea43a754cfd031f32c9278d07f20062f2eb82b))
* **docs:** Add 0.13.x docs to site ([38b49cd](https://github.com/lakekeeper/lakekeeper/commit/38b49cd018557f3cf300d314cdb785351336ab33))
* **docs:** clarify OpenID audience takes a comma-separated OR list ([#1938](https://github.com/lakekeeper/lakekeeper/issues/1938)) ([398ed2e](https://github.com/lakekeeper/lakekeeper/commit/398ed2ef3d4db58f0821ecd9a685a3b9e9a956be))
* **docs:** document INSECURE_ALLOW_UNAUTHENTICATED ([81d0eb9](https://github.com/lakekeeper/lakekeeper/commit/81d0eb9185c4bfb936a2f1332832c6fa583a4ce8))
* **docs:** Document Table Metadata Cache ([b22f5e8](https://github.com/lakekeeper/lakekeeper/commit/b22f5e8e2b868675194f25b3822a524820d7c1bb))
* **docs:** idp_id validation and unknown-key refusal ([834eb9c](https://github.com/lakekeeper/lakekeeper/commit/834eb9c908279bc4ae97927f97083b94e6db709e))
* **docs:** Improve entra role provider table layout ([4c645cc](https://github.com/lakekeeper/lakekeeper/commit/4c645cc99c4450921454baacbc6dfd5a2f3066d1))
* **docs:** Okta Role Provider ([cab29ec](https://github.com/lakekeeper/lakekeeper/commit/cab29ec67643a3df977db803b4dada89a53fd9c4))
* **docs:** Sync documentation from enterprise repo ([#1884](https://github.com/lakekeeper/lakekeeper/issues/1884)) ([d12eb6e](https://github.com/lakekeeper/lakekeeper/commit/d12eb6ee6045448acf4298158cc8346c1148a060))
* **docs:** Sync documentation from enterprise repo ([#1887](https://github.com/lakekeeper/lakekeeper/issues/1887)) ([706562d](https://github.com/lakekeeper/lakekeeper/commit/706562d1ab29a2c5b06005ebdac4c65af7ffcfcf))
* **docs:** Sync documentation from enterprise repo ([#1907](https://github.com/lakekeeper/lakekeeper/issues/1907)) ([8d89d2b](https://github.com/lakekeeper/lakekeeper/commit/8d89d2b9089008db81788b9ff220967d8407d63b))
* **docs:** Sync documentation from enterprise repo ([#1911](https://github.com/lakekeeper/lakekeeper/issues/1911)) ([8c29d10](https://github.com/lakekeeper/lakekeeper/commit/8c29d1045323f6732ee4d3389304493db0f26865))
* **docs:** Sync documentation from enterprise repo ([#1922](https://github.com/lakekeeper/lakekeeper/issues/1922)) ([865560a](https://github.com/lakekeeper/lakekeeper/commit/865560aeb22f5115f3370b62313aca2781cf2ecf))
* **docs:** Sync documentation from enterprise repo ([#1956](https://github.com/lakekeeper/lakekeeper/issues/1956)) ([16eb94d](https://github.com/lakekeeper/lakekeeper/commit/16eb94d013530a6620b48e333323c15083d4ab08))
* **docs:** Sync documentation from enterprise repo ([#1988](https://github.com/lakekeeper/lakekeeper/issues/1988)) ([be779b3](https://github.com/lakekeeper/lakekeeper/commit/be779b3fec2c6415cb52600fa39d7740ed5e9a54))
* **docs:** Sync documentation from lakekeeper plus ([#2003](https://github.com/lakekeeper/lakekeeper/issues/2003)) ([1248add](https://github.com/lakekeeper/lakekeeper/commit/1248addb46333fba24173a6aaeff137948f6145b))
* **docs:** Sync documentation from lakekeeper plus ([#2041](https://github.com/lakekeeper/lakekeeper/issues/2041)) ([a96dd82](https://github.com/lakekeeper/lakekeeper/commit/a96dd82472dcd83b4ff9a35383c2e0f4263fa80c))
* iceberg-rust fork version bump ([#1900](https://github.com/lakekeeper/lakekeeper/issues/1900)) ([caa1b05](https://github.com/lakekeeper/lakekeeper/commit/caa1b0568967a903db32e0eea9073506645f66d8))
* Improve OpenAPI for generators ([#1942](https://github.com/lakekeeper/lakekeeper/issues/1942)) ([00a3378](https://github.com/lakekeeper/lakekeeper/commit/00a3378048a9ca571a7e7c646a4d3ee800f876be))
* make audit log verion checks more robust ([#2074](https://github.com/lakekeeper/lakekeeper/issues/2074)) ([a6d760f](https://github.com/lakekeeper/lakekeeper/commit/a6d760fdd8b1e25227f54d6b63b82ef3fd24915b))
* post-migration hook for tables with divergent casing ([#2014](https://github.com/lakekeeper/lakekeeper/issues/2014)) ([e7e6651](https://github.com/lakekeeper/lakekeeper/commit/e7e66510a8913c308a645bd911f104e7d7741373))
* seaweedfs just test seaweedfs and rename minio tests to s3 compat tests ([#1982](https://github.com/lakekeeper/lakekeeper/issues/1982)) ([ec8895d](https://github.com/lakekeeper/lakekeeper/commit/ec8895dabcedbadc4f3d7cf7b718654b62e0df24))
* **test-utils:** let the test builder set admission_roles ([#1909](https://github.com/lakekeeper/lakekeeper/issues/1909)) ([46c8b5b](https://github.com/lakekeeper/lakekeeper/commit/46c8b5b042972eb1a6fe05dfd10d83ed5496469d))
* **toolchain:** update Rust to nightly-2026-06-28 and use it in CI ([#2037](https://github.com/lakekeeper/lakekeeper/issues/2037)) ([0371fd6](https://github.com/lakekeeper/lakekeeper/commit/0371fd6da8e4961359524cfc11a887993ad63292))
* **ui:** Update to 0.22.0 ([#1997](https://github.com/lakekeeper/lakekeeper/issues/1997)) ([bb59f03](https://github.com/lakekeeper/lakekeeper/commit/bb59f03998945f988fc698e111d15af62c2f1ccc))
* use Silo for object storage in tests and examples ([#2019](https://github.com/lakekeeper/lakekeeper/issues/2019)) ([e0f9ec4](https://github.com/lakekeeper/lakekeeper/commit/e0f9ec44c10c0bea969a7054d893fbdcc3170bc0))

## [0.13.1](https://github.com/lakekeeper/lakekeeper/compare/v0.13.0...v0.13.1) (2026-06-30)


### Bug Fixes

* **UI:** Update Console to 0.19.0 / remove leading slash for default client_id ([ac1094a](https://github.com/lakekeeper/lakekeeper/commit/ac1094a52e51da586c60a27159f9720784eb66e7))

## [0.13.0](https://github.com/lakekeeper/lakekeeper/compare/v0.12.3...v0.13.0) (2026-06-30)


### ⚠ BREAKING CHANGES

* the default storage layout for newly created namespaces changed from <base>/<parent-namespace-uuid>/<tabular-uuid> to <base>/<tabular-uuid>.
* **authz:** `CatalogRoleAction` gains a non-unit variant and `RoleAction` is no longer `Copy`; downstream authorizer implementations must handle `UpdateSourceSystem`, and the rebind now requires membership-control permission rather than plain update.
* **authz:** `Authorizer::are_allowed_*_actions_impl` return `Result<Vec<AuthorizationDecision>, _>` instead of `Result<Vec<bool>, _>`. Implementors map their per-decision diagnostics into `AuthorizationDecision` (or `vec![AuthorizationDecision::allow(); n]` / `.map(AuthorizationDecision::from)` for backends without diagnostics).
* **events:** split nats + kafka backends into separate crates ([#1814](https://github.com/lakekeeper/lakekeeper/issues/1814))
* **storage:** split lakekeeper-storage-postgres into separate crate ([#1812](https://github.com/lakekeeper/lakekeeper/issues/1812))

### Features

* **authn:** add pluggable post-authentication admission gates ([#1865](https://github.com/lakekeeper/lakekeeper/issues/1865)) ([a00d597](https://github.com/lakekeeper/lakekeeper/commit/a00d59766fd09043d556af2ba1d4af9eae5e39b0))
* **authn:** let admission gates contribute resolved roles ([#1866](https://github.com/lakekeeper/lakekeeper/issues/1866)) ([b92c902](https://github.com/lakekeeper/lakekeeper/commit/b92c9020710da87447957c11c72caf95d6c223e5))
* **authn:** pass the caller's bearer token to admission gates ([#1869](https://github.com/lakekeeper/lakekeeper/issues/1869)) ([9147ec0](https://github.com/lakekeeper/lakekeeper/commit/9147ec00c86f50109dbba03a031490538f87f5a8))
* **authn:** support multiple OIDC providers via LAKEKEEPER__OPENID_PROVIDERS ([#1760](https://github.com/lakekeeper/lakekeeper/issues/1760)) ([c54a991](https://github.com/lakekeeper/lakekeeper/commit/c54a991776613711812b93566560d08dd59efe33))
* **authz:** add load_and_authorize_generic_table_operation ([#1813](https://github.com/lakekeeper/lakekeeper/issues/1813)) ([f8c8007](https://github.com/lakekeeper/lakekeeper/commit/f8c800747d0067dfeb898867b998dae3696df5f4))
* **authz:** carry force/purge/recursive context on delete actions ([#1860](https://github.com/lakekeeper/lakekeeper/issues/1860)) ([9af0a3f](https://github.com/lakekeeper/lakekeeper/commit/9af0a3f141dd27e6de7067a4117c76a6651f34dd))
* **authz:** gate role source-system rebind as a destination-aware action ([#1848](https://github.com/lakekeeper/lakekeeper/issues/1848)) ([e02fbc0](https://github.com/lakekeeper/lakekeeper/commit/e02fbc05eae37d52404a261014c88541c8012b3d))
* **authz:** surface contributing policies in authorization audit events ([#1844](https://github.com/lakekeeper/lakekeeper/issues/1844)) ([cca7bce](https://github.com/lakekeeper/lakekeeper/commit/cca7bce586e1685df23fc45a104c78af2ef23a01))
* **cache:** dedup role/project identity in the user-assignments cache ([#1841](https://github.com/lakekeeper/lakekeeper/issues/1841)) ([211d1a1](https://github.com/lakekeeper/lakekeeper/commit/211d1a1382db53ba50826156ab1e1d19b559816f))
* **cache:** jitter cache TTLs and add role-membership fan-out metric ([#1837](https://github.com/lakekeeper/lakekeeper/issues/1837)) ([1b97d53](https://github.com/lakekeeper/lakekeeper/commit/1b97d536c0f8c47cbcee57bf35cd282f12cd04c9))
* **cache:** single-flight the hot cache read-throughs ([#1833](https://github.com/lakekeeper/lakekeeper/issues/1833)) ([a39e606](https://github.com/lakekeeper/lakekeeper/commit/a39e606924eeb63c69c453882892d279cda85c9a))
* **deps:** bump console to v0.18.1 ([#1871](https://github.com/lakekeeper/lakekeeper/issues/1871)) ([228ebe1](https://github.com/lakekeeper/lakekeeper/commit/228ebe1f9cf43fb5fdaecb4616ea525cf5a0679e))
* **deps:** bump console to v0.18.2 ([#1872](https://github.com/lakekeeper/lakekeeper/issues/1872)) ([e732aeb](https://github.com/lakekeeper/lakekeeper/commit/e732aebaaea1fa3be4feea033222cd919525d559))
* **events:** add timing instrumentation to event listener dispatch ([#1863](https://github.com/lakekeeper/lakekeeper/issues/1863)) ([f146ada](https://github.com/lakekeeper/lakekeeper/commit/f146ada3de150a4108f8ad771a3102b3b873622f))
* **examples:** use SeaweedFS instead of MinIO in docker-compose examples ([#1811](https://github.com/lakekeeper/lakekeeper/issues/1811)) ([3e4084a](https://github.com/lakekeeper/lakekeeper/commit/3e4084a7714b661508c80ce82e8e90a775b78f36))
* flat ({uuid}-only) layout is the new default storage layout ([#1853](https://github.com/lakekeeper/lakekeeper/issues/1853)) ([acd19e4](https://github.com/lakekeeper/lakekeeper/commit/acd19e4dad991446ec1f9eeb8aa62f15a44e3843))
* Generic Table API with Lance ([#1673](https://github.com/lakekeeper/lakekeeper/issues/1673)) ([a474476](https://github.com/lakekeeper/lakekeeper/commit/a47447670f45b1b5315bd036bfc140dbc998d994))
* **metrics:** add client-side Postgres connection-pool metrics ([#1838](https://github.com/lakekeeper/lakekeeper/issues/1838)) ([7916505](https://github.com/lakekeeper/lakekeeper/commit/791650571da769679a2037102a9737eb4fc84cfa))
* **migrations:** refuse to start against a newer (downgraded) database ([#1861](https://github.com/lakekeeper/lakekeeper/issues/1861)) ([d8de0db](https://github.com/lakekeeper/lakekeeper/commit/d8de0db84e2427a15b66ba45867b782d5be40092))
* **role:** capability-gated system-role seeder + fatal backfill ([#1784](https://github.com/lakekeeper/lakekeeper/issues/1784)) ([5b74867](https://github.com/lakekeeper/lakekeeper/commit/5b748678d88cf8a6fa03b44641a9af9ddb9de2d1))
* **roles:** backend support for role-in-role membership ([#1816](https://github.com/lakekeeper/lakekeeper/issues/1816)) ([47489d8](https://github.com/lakekeeper/lakekeeper/commit/47489d8a7f1ef6c086c0ae997da86d696fa3a71e))
* **roles:** bound role-in-role nesting depth at write time ([#1819](https://github.com/lakekeeper/lakekeeper/issues/1819)) ([1440e1d](https://github.com/lakekeeper/lakekeeper/commit/1440e1d1a372ce5a5bb1f7e93352a4e913c19420))
* **roles:** role-membership backend foundation + consistency hardening ([#1824](https://github.com/lakekeeper/lakekeeper/issues/1824)) ([c6f1327](https://github.com/lakekeeper/lakekeeper/commit/c6f13277a7f49b8a4c6c078367c3cc64f072bace))
* **roles:** role-membership management API ([#1829](https://github.com/lakekeeper/lakekeeper/issues/1829)) ([8c5da57](https://github.com/lakekeeper/lakekeeper/commit/8c5da57323fca8503ebe8aa2a4b4cadbc23a6507))
* **roles:** role-membership management API (users + nested roles) ([8c5da57](https://github.com/lakekeeper/lakekeeper/commit/8c5da57323fca8503ebe8aa2a4b4cadbc23a6507))
* **s3:** vend SSE-KMS config to clients for KMS-encrypted warehouses ([#1847](https://github.com/lakekeeper/lakekeeper/issues/1847)) ([de8fc08](https://github.com/lakekeeper/lakekeeper/commit/de8fc08fd1544a17e38d8787de0d1a277a62c24d))
* **storage:** emit Iceberg 1.11 signer.uri/signer.endpoint properties ([#1820](https://github.com/lakekeeper/lakekeeper/issues/1820)) ([dc7eede](https://github.com/lakekeeper/lakekeeper/commit/dc7eede89585ef91e008be92d62d08c3ea303a9e))
* Support Private Endpoints and Onelake/Fabric Storage Accounts ([#1840](https://github.com/lakekeeper/lakekeeper/issues/1840)) ([c439334](https://github.com/lakekeeper/lakekeeper/commit/c43933421f1ee84a90ebcaa576aec27cf7d8e3b9))
* **tasks:** add POST .../task-queue/{queue_name}/schedule endpoint ([#1783](https://github.com/lakekeeper/lakekeeper/issues/1783)) ([cd4f820](https://github.com/lakekeeper/lakekeeper/commit/cd4f82089d5f87425025352d96248f6027cea464))
* **tasks:** surface failure message in task details ([#1873](https://github.com/lakekeeper/lakekeeper/issues/1873)) ([7ba4d44](https://github.com/lakekeeper/lakekeeper/commit/7ba4d4438492f799d9bdd7a5d72ebe592cc546ee))
* **ui:** bump console to v0.15.1 ([#1855](https://github.com/lakekeeper/lakekeeper/issues/1855)) ([01e62ef](https://github.com/lakekeeper/lakekeeper/commit/01e62ef943483efa1c98d3b80afe7376eb07c5d1))
* **warehouse:** add managed-by ownership to lock spec to instance admins ([#1828](https://github.com/lakekeeper/lakekeeper/issues/1828)) ([eb6983f](https://github.com/lakekeeper/lakekeeper/commit/eb6983fc6ae45442ed7b15f9e3764ae981139cfc))
* **warehouse:** per-warehouse Iceberg table format-version policy ([#1786](https://github.com/lakekeeper/lakekeeper/issues/1786)) ([f5e77df](https://github.com/lakekeeper/lakekeeper/commit/f5e77df519cee5ecc15764a226fb95f7f1586bd2))


### Bug Fixes

* **authz:** evict role-assignment caches when deleting a role ([#1830](https://github.com/lakekeeper/lakekeeper/issues/1830)) ([8862549](https://github.com/lakekeeper/lakekeeper/commit/886254954d8de533111656e9c9cfe84bc6e32348))
* **cache:** serialize invalidation with the read-through loader (by-id resurrection race) ([#1843](https://github.com/lakekeeper/lakekeeper/issues/1843)) ([119db74](https://github.com/lakekeeper/lakekeeper/commit/119db7460a11ac5e4186f202cc29ecb3c9f8c510))
* **config:** resolve GET /config warehouse directly, drop project-level authz ([#1788](https://github.com/lakekeeper/lakekeeper/issues/1788)) ([608e847](https://github.com/lakekeeper/lakekeeper/commit/608e847a35ad3807cf13c552dbc9c04aca8fdd06))
* **deps:** update anyhow to 1.0.103 (RUSTSEC-2026-0190) ([16b57fd](https://github.com/lakekeeper/lakekeeper/commit/16b57fd3b15f9218b1b54397b73c40cf4822f741))
* **io:** bound batch-delete concurrency to avoid connection exhaustion ([45c8db0](https://github.com/lakekeeper/lakekeeper/commit/45c8db0e657615cd64394a3fb9de3cdd125f4524))
* **io:** make ADLS retry budget span connect timeouts ([#1815](https://github.com/lakekeeper/lakekeeper/issues/1815)) ([5e89416](https://github.com/lakekeeper/lakekeeper/commit/5e89416dd7fd26bdc7008f347ee05e2b53b58080))
* **io:** retry transient failures when acquiring storage OAuth tokens ([#1827](https://github.com/lakekeeper/lakekeeper/issues/1827)) ([3ff4036](https://github.com/lakekeeper/lakekeeper/commit/3ff40360c203842e15b5483bfe924a1e8a193f5c))
* **postgres:** switch migration lock to pg_advisory_xact_lock ([#1790](https://github.com/lakekeeper/lakekeeper/issues/1790)) ([83fe080](https://github.com/lakekeeper/lakekeeper/commit/83fe080f81fbb54e5ee1af0eeeee1a233d3e52f4))
* return 503 for unhealthy health endpoint ([#1802](https://github.com/lakekeeper/lakekeeper/issues/1802)) ([aca51e7](https://github.com/lakekeeper/lakekeeper/commit/aca51e72b1e5326685f996445f948c5f466c3e35))
* **roles:** evict membership caches on role source-system rebind ([#1849](https://github.com/lakekeeper/lakekeeper/issues/1849)) ([5cc1433](https://github.com/lakekeeper/lakekeeper/commit/5cc1433324b0017b099279f6769eeba210768997))
* **s3:** keep AWS STS vended-credential policy within the packed-size limit ([#1857](https://github.com/lakekeeper/lakekeeper/issues/1857)) ([b86ccd5](https://github.com/lakekeeper/lakekeeper/commit/b86ccd5340d536ee443e89b60494c55dc4cf3114))
* **tables:** don't return 304 on loadTable once vended credentials expired ([#1862](https://github.com/lakekeeper/lakekeeper/issues/1862)) ([c492020](https://github.com/lakekeeper/lakekeeper/commit/c492020154fdf8e18933b349ffbb2ba0835c8d45))
* **tasks:** stop post-migration cleanup hook spinning to the pagination cap ([#1876](https://github.com/lakekeeper/lakekeeper/issues/1876)) ([87fc710](https://github.com/lakekeeper/lakekeeper/commit/87fc710240f8ae8f05f5611fe110d7006c3197d6))


### Documentation

* Docs:  ([a39e606](https://github.com/lakekeeper/lakekeeper/commit/a39e606924eeb63c69c453882892d279cda85c9a))
* **authorization-cedar:** map Cedar actions to audit log action_names ([7ad1cd9](https://github.com/lakekeeper/lakekeeper/commit/7ad1cd91c40739e3619086f8116f0ac31ba1a0c7))
* **authz:** document persist_token_roles for definer views ([89277d7](https://github.com/lakekeeper/lakekeeper/commit/89277d7b625d0183e383c886a361d9b0708f7eec))
* **maintenance:** note encrypted tables are skipped by expire/orphan-file jobs ([d2ff38f](https://github.com/lakekeeper/lakekeeper/commit/d2ff38feae0abccde9cd780ee20eb27ba8884590))
* **openapi:** clarify purgeRequested default vs. Lakekeeper behaviour ([#1836](https://github.com/lakekeeper/lakekeeper/issues/1836)) ([5e9da34](https://github.com/lakekeeper/lakekeeper/commit/5e9da34b131d2f78c6c3f8d7cee301d788c7be36)), closes [#1832](https://github.com/lakekeeper/lakekeeper/issues/1832)
* publish enterprise release notes; fix Cedar global_role_ids requirement ([#1821](https://github.com/lakekeeper/lakekeeper/issues/1821)) ([eb154b1](https://github.com/lakekeeper/lakekeeper/commit/eb154b14ba0e51b10451088e7daaefb6e8676d11))
* refresh landing page, restructure API docs, lighten per-page assets ([#1826](https://github.com/lakekeeper/lakekeeper/issues/1826)) ([8c7b4c0](https://github.com/lakekeeper/lakekeeper/commit/8c7b4c021518160aae5c5fbd73240199fad2e1e4))
* **release-notes:** curate site Release Notes page + add release runbook ([#1817](https://github.com/lakekeeper/lakekeeper/issues/1817)) ([92435c1](https://github.com/lakekeeper/lakekeeper/commit/92435c174ae4316d6975a1030f3c8546320d632c))
* **release:** fix v0.13.0 role-membership note; add changelog-curation guidance ([9c3e50d](https://github.com/lakekeeper/lakekeeper/commit/9c3e50dd774b48d90e85ef6b484cc8ff98c3116f))
* **roles:** correct role-membership API doc inaccuracies ([#1877](https://github.com/lakekeeper/lakekeeper/issues/1877)) ([d12dfba](https://github.com/lakekeeper/lakekeeper/commit/d12dfba0c20634d914abfd60c15586949fe138cc))


### Miscellaneous Chores

* **authz-openfga:** refactor / decouple reconcile from Postgres/sqlx ([#1789](https://github.com/lakekeeper/lakekeeper/issues/1789)) ([27a0b24](https://github.com/lakekeeper/lakekeeper/commit/27a0b24289a0438623c74ac4d98d8e4a1696ea2e))
* **authz:** remove unused intermediate OpenFGA model versions ([#1787](https://github.com/lakekeeper/lakekeeper/issues/1787)) ([c7bcddd](https://github.com/lakekeeper/lakekeeper/commit/c7bcddd2017331fd76cb0fd553c473d9eeb0e940))
* **authz:** rename role-rebind context keys to requested_provider_id/requested_source_id ([b6a4b1d](https://github.com/lakekeeper/lakekeeper/commit/b6a4b1d58a86995d99717b84f11dab8144a55118))
* **ci:** free disk space before Docker image builds ([#1842](https://github.com/lakekeeper/lakekeeper/issues/1842)) ([dc137bc](https://github.com/lakekeeper/lakekeeper/commit/dc137bc1074c2361476d87a7544045e56688f231))
* **deps:** batch GitHub Actions updates ([#1803](https://github.com/lakekeeper/lakekeeper/issues/1803)) ([7cc3128](https://github.com/lakekeeper/lakekeeper/commit/7cc3128c6242a1cbdc8d6ca32b0d80027202ae75))
* **deps:** switch openfga-client from git rev to crates.io v0.6.0 ([058ddec](https://github.com/lakekeeper/lakekeeper/commit/058ddec3d5d783f7c8e5ab5a94c1abd730e546af))
* **deps:** update busybox docker tag to v1.38.0 ([#1808](https://github.com/lakekeeper/lakekeeper/issues/1808)) ([2b77200](https://github.com/lakekeeper/lakekeeper/commit/2b7720036db53795a615fa236705181c3236bc60))
* **deps:** update Cargo.lock ([#1785](https://github.com/lakekeeper/lakekeeper/issues/1785)) ([f8c876b](https://github.com/lakekeeper/lakekeeper/commit/f8c876bb4cc6f0b1749a72fdbd04baac6e2709dd))
* **deps:** update dependency mkdocs-material to v9.7.6 ([#1804](https://github.com/lakekeeper/lakekeeper/issues/1804)) ([eac8949](https://github.com/lakekeeper/lakekeeper/commit/eac89493f0a8297aa7490f5df8beb2d054ec73fc))
* **deps:** update rust crate similar to v3 ([#1694](https://github.com/lakekeeper/lakekeeper/issues/1694)) ([ee1c262](https://github.com/lakekeeper/lakekeeper/commit/ee1c26298aaeaa8dc8df53ab0764ed49d48fe52d))
* **docker:** migrate base images from Debian bookworm to trixie ([#1794](https://github.com/lakekeeper/lakekeeper/issues/1794)) ([4105808](https://github.com/lakekeeper/lakekeeper/commit/4105808fff2d52da47b6929e541ef026c7cc9dff))
* **docs:** add a per-PR docs link-check gate ([#1823](https://github.com/lakekeeper/lakekeeper/issues/1823)) ([cc0d455](https://github.com/lakekeeper/lakekeeper/commit/cc0d455b25c45676dbfe7e44eeddca64599428f0))
* **docs:** Add EntraID-Graph Role Provider docs ([#1870](https://github.com/lakekeeper/lakekeeper/issues/1870)) ([656bb90](https://github.com/lakekeeper/lakekeeper/commit/656bb901fdef217682b24a5e0ab94a1ca2473202))
* **docs:** Add OneLake availablilty note ([5b02770](https://github.com/lakekeeper/lakekeeper/commit/5b02770cb17fb3b782a61102bb52e55b0fec7c0f))
* **docs:** Admission Gate kebab-case ([ef9ff3a](https://github.com/lakekeeper/lakekeeper/commit/ef9ff3a8c25ce5d85e8a2b5e570df27148bddde1))
* **docs:** Mention support for Azure & GCS vended credentials for Trino & Starburst ([#1864](https://github.com/lakekeeper/lakekeeper/issues/1864)) ([a58e401](https://github.com/lakekeeper/lakekeeper/commit/a58e40171f9572647973b7b270f84deaa7e7cef1))
* **docs:** Sync documentation from enterprise repo ([#1818](https://github.com/lakekeeper/lakekeeper/issues/1818)) ([699d43a](https://github.com/lakekeeper/lakekeeper/commit/699d43af122add45e1baef11d3803287d404c3ad))
* **docs:** Sync documentation from enterprise repo ([#1825](https://github.com/lakekeeper/lakekeeper/issues/1825)) ([18339d4](https://github.com/lakekeeper/lakekeeper/commit/18339d44d1cd7aecde0d4d7dce36ed82df2a9230))
* **docs:** Sync documentation from enterprise repo ([#1845](https://github.com/lakekeeper/lakekeeper/issues/1845)) ([c1189d4](https://github.com/lakekeeper/lakekeeper/commit/c1189d4eb09c3569d8cbc5bf3328884e09964b3d))
* **docs:** Update Admission Gates JSON body docs ([8e971e3](https://github.com/lakekeeper/lakekeeper/commit/8e971e37eecaa3c16655c116b4713a37ea42bd0c))
* **events:** split nats + kafka backends into separate crates ([#1814](https://github.com/lakekeeper/lakekeeper/issues/1814)) ([600c3fa](https://github.com/lakekeeper/lakekeeper/commit/600c3fab9d11181813a4ae5eed7511636b9edce3))
* **examples:** use SeaweedFS 4.36 and drop the Admin action ([#1867](https://github.com/lakekeeper/lakekeeper/issues/1867)) ([047807e](https://github.com/lakekeeper/lakekeeper/commit/047807e9446ea873503c7584ce4676c1809bd098))
* **readme:** Update Overview Image ([#1868](https://github.com/lakekeeper/lakekeeper/issues/1868)) ([198efeb](https://github.com/lakekeeper/lakekeeper/commit/198efeb786d9a3064863c678c0f184b32789b7fa))
* **storage:** split lakekeeper-storage-postgres into separate crate ([#1812](https://github.com/lakekeeper/lakekeeper/issues/1812)) ([72f0ebd](https://github.com/lakekeeper/lakekeeper/commit/72f0ebde98561227bb9130197cdd82eedf677432))
* **ui:** Update console 0.18.3 ([#1875](https://github.com/lakekeeper/lakekeeper/issues/1875)) ([5526be4](https://github.com/lakekeeper/lakekeeper/commit/5526be42d4884d7045a2d2c3fb1bfa5dcd723061))

## [0.12.3](https://github.com/lakekeeper/lakekeeper/compare/v0.12.2...v0.12.3) (2026-05-26)


### Features

* add LAKEKEEPER__UI__ENABLE_SURVEYS opt-out flag ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **migrations:** atomic core + extension migrations ([aa734bf](https://github.com/lakekeeper/lakekeeper/commit/aa734bffcacd98566aa670f62341a4455833496c))
* **role:** accept Into&lt;Arc&lt;RoleProviderId&gt;&gt; in RoleIdent::new ([#1758](https://github.com/lakekeeper/lakekeeper/issues/1758)) ([60ac97d](https://github.com/lakekeeper/lakekeeper/commit/60ac97d652d105be8a4fca99f2ecc84bdebf5430))
* RoleIdent cheap cloning / inner Arc for provider ([#1757](https://github.com/lakekeeper/lakekeeper/issues/1757)) ([78b3009](https://github.com/lakekeeper/lakekeeper/commit/78b3009fefab629d151c0ffd25a5baa5275fcd31))
* **role:** reserve `system` provider for catalog-managed roles ([#1776](https://github.com/lakekeeper/lakekeeper/issues/1776)) ([0441112](https://github.com/lakekeeper/lakekeeper/commit/044111241dd1c15fd955323575b692756f7c1ae9))
* **server:** add read-only maintenance mode ([#1765](https://github.com/lakekeeper/lakekeeper/issues/1765)) ([5279d69](https://github.com/lakekeeper/lakekeeper/commit/5279d69dcaa29e78a8b435a8fb9b36d109c47978))
* **ui:** "Export for GitHub" button and dialog in Server Overview — copies / downloads a JSON support bundle (server info + UI config, no tokens) ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **ui:** "Export for GitHub" item in AppBar help menu ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **ui:** Feedback button at the right of the AppBar with 1-10 rating, discovery source select (incl. "Other"), and 2000-char improvements field; pre-fills a mailto draft to info@vakamo.com ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **ui:** Show role provider id in overfiew (v0.14.3) ([c7c2c1b](https://github.com/lakekeeper/lakekeeper/commit/c7c2c1b836f60937e8788df4bab7b3dc2e88e14e))
* **ui:** two-column Server Information + Console layout in Server Settings ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **ui:** User Surveys row in UI Configuration (toggle from VITE_ENABLE_USER_SURVEYS) ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **users:** drop unique-email constraint ([#1755](https://github.com/lakekeeper/lakekeeper/issues/1755)) ([bfd2812](https://github.com/lakekeeper/lakekeeper/commit/bfd2812fa3b9f8ec30824340d465a15c9f5cc546))


### Bug Fixes

* **ci:** hashicorp/vault non-root entrypoint ([0ea1f47](https://github.com/lakekeeper/lakekeeper/commit/0ea1f4735f45de1b425063f8c401895a99f35614))
* inconsistency between link text and target ([#1753](https://github.com/lakekeeper/lakekeeper/issues/1753)) ([d01dd94](https://github.com/lakekeeper/lakekeeper/commit/d01dd94720fe6bff9ac73efba763896dab710be5))
* **kv2:** replace stale vault health status ([#1773](https://github.com/lakekeeper/lakekeeper/issues/1773)) ([4176ad5](https://github.com/lakekeeper/lakekeeper/commit/4176ad5d2368a630d44fb5313ceba8c3fdb2245f))
* **postgres/migrations:** rewrite namespace trigger so pg_restore can replay it ([#1781](https://github.com/lakekeeper/lakekeeper/issues/1781)) ([14f224d](https://github.com/lakekeeper/lakekeeper/commit/14f224d63181725483184ee21be7aa15926abd3e))
* **stats:** assert relative deltas to tolerate bucket straddling ([0ea1f47](https://github.com/lakekeeper/lakekeeper/commit/0ea1f4735f45de1b425063f8c401895a99f35614))
* table property removal lost when no properties remain ([#1767](https://github.com/lakekeeper/lakekeeper/issues/1767)) ([3055b0a](https://github.com/lakekeeper/lakekeeper/commit/3055b0a6c888b752b2b6c014d6e8bbc743acd96f))
* **ui:** show Lakekeeper Version (drop Enterprise Version row when running OSS edition) ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **view:** preserve protection during view commits ([#1770](https://github.com/lakekeeper/lakekeeper/issues/1770)) ([bf4c409](https://github.com/lakekeeper/lakekeeper/commit/bf4c40907bfddefe6590bbd52af5bb8bc5d5c3ef))
* **view:** respect force=true in soft-delete warehouses on drop ([#1779](https://github.com/lakekeeper/lakekeeper/issues/1779)) ([c1b4357](https://github.com/lakekeeper/lakekeeper/commit/c1b4357b0efd659ea9a4920d5c31964b4ef62aae))


### Documentation

* **example:** add Firebolt section to documented engines ([#1759](https://github.com/lakekeeper/lakekeeper/issues/1759)) ([ab030b1](https://github.com/lakekeeper/lakekeeper/commit/ab030b10cf74ce47f3bab66bc18a8f1ec0cc9d2b))
* **role-provider:** document Search and Branching LDAP modes ([05cce57](https://github.com/lakekeeper/lakekeeper/commit/05cce5797d3321ce30c59e034f19a3861c39cd88))


### Miscellaneous Chores

* Bridge lakekeeper-io to Iceberg Storage trait ([#1734](https://github.com/lakekeeper/lakekeeper/issues/1734)) ([a152365](https://github.com/lakekeeper/lakekeeper/commit/a15236583a61f0ef50ccb0228d0b3b7833df3ab9))
* Bump MSRV to 1.94 ([aa734bf](https://github.com/lakekeeper/lakekeeper/commit/aa734bffcacd98566aa670f62341a4455833496c))
* **deps:** bump @lakekeeper/console-components to v0.6.2 (Renovate batches: eslint, vue-router / vue-tsc / eslint-plugin-vue, sql-formatter, @codemirror/view; README typos; @hey-api/openapi-ts 0.97 SDK regen) ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* **deps:** sqlx v0.9.0 ([aa734bf](https://github.com/lakekeeper/lakekeeper/commit/aa734bffcacd98566aa670f62341a4455833496c))
* **docs:** Improve remove orphan file docs ([79b9d46](https://github.com/lakekeeper/lakekeeper/commit/79b9d4630cc8804cc483c2d85ba2ed0430ac110a))
* **docs:** Update plus OpenAPI (remove orphan files) ([bf77a59](https://github.com/lakekeeper/lakekeeper/commit/bf77a590f4fe27f07d42d44534a1518c8f87fd65))
* **refactor:** split TabularRow into core and properties variants ([#1777](https://github.com/lakekeeper/lakekeeper/issues/1777)) ([30a9259](https://github.com/lakekeeper/lakekeeper/commit/30a925901f79e8e8b6b8520999c674f79a20a785))
* **ui:** dependencies page reads installed lib version from node_modules (no longer needs a sibling repo checkout) ([719150b](https://github.com/lakekeeper/lakekeeper/commit/719150bed3b700308ff5954217cfad8aac5ba9cf))
* Update dependencies ([#1754](https://github.com/lakekeeper/lakekeeper/issues/1754)) ([bd2c57c](https://github.com/lakekeeper/lakekeeper/commit/bd2c57cac9b36ff6f036c590c5a7e39197ec966d))

## [0.12.2](https://github.com/lakekeeper/lakekeeper/compare/v0.12.1...v0.12.2) (2026-05-10)


### Features

* **io:** canonicalise Location at parse time to avoid aliases ([#1743](https://github.com/lakekeeper/lakekeeper/issues/1743)) ([7e6f257](https://github.com/lakekeeper/lakekeeper/commit/7e6f257cacf1fb95a9f89bc04b6bd0b3ff1f85ed))
* **io:** expose object size on FileInfo ([#1741](https://github.com/lakekeeper/lakekeeper/issues/1741)) ([3ec87dd](https://github.com/lakekeeper/lakekeeper/commit/3ec87dd56f707aadd7f1ae26e8a22aa23dfd1343))


### Bug Fixes

* **adls:** pre-encode `%` in blob name to defeat SDK alias collapse ([#1746](https://github.com/lakekeeper/lakekeeper/issues/1746)) ([2e8aea5](https://github.com/lakekeeper/lakekeeper/commit/2e8aea51a438b38c7369d21f35279bd8ccdb9ea8))
* **postgres:** apply pg_acquire_timeout to all pool initializations ([#1744](https://github.com/lakekeeper/lakekeeper/issues/1744)) ([3af2055](https://github.com/lakekeeper/lakekeeper/commit/3af2055c19f4e54db4bd90ec852dcef27d63eb64))
* **storage:** harden STS/CEL credential policies against path injection ([#1740](https://github.com/lakekeeper/lakekeeper/issues/1740)) ([8531e7b](https://github.com/lakekeeper/lakekeeper/commit/8531e7b210a7e953749ff180f780a767efba6fbb))


### Miscellaneous Chores

* **docs:** Update Cedarschema ([cf796f6](https://github.com/lakekeeper/lakekeeper/commit/cf796f6de006fcd2f110b5bc384befa6e27f0a93))
* **main:** release 0.12.1 ([#1742](https://github.com/lakekeeper/lakekeeper/issues/1742)) ([b5c98a3](https://github.com/lakekeeper/lakekeeper/commit/b5c98a3de56396c51d81590f92e957fec27f48d3))
* Release-as 0.12.2 ([db043b3](https://github.com/lakekeeper/lakekeeper/commit/db043b3e089f11324a8fac1a5c3bfba475497bc6))

## [0.12.1](https://github.com/lakekeeper/lakekeeper/compare/v0.12.1...v0.12.1) (2026-05-09)


### Features

* **io:** canonicalise Location at parse time to avoid aliases ([#1743](https://github.com/lakekeeper/lakekeeper/issues/1743)) ([7e6f257](https://github.com/lakekeeper/lakekeeper/commit/7e6f257cacf1fb95a9f89bc04b6bd0b3ff1f85ed))
* **io:** expose object size on FileInfo ([#1741](https://github.com/lakekeeper/lakekeeper/issues/1741)) ([3ec87dd](https://github.com/lakekeeper/lakekeeper/commit/3ec87dd56f707aadd7f1ae26e8a22aa23dfd1343))


### Bug Fixes

* **adls:** pre-encode `%` in blob name to defeat SDK alias collapse ([#1746](https://github.com/lakekeeper/lakekeeper/issues/1746)) ([2e8aea5](https://github.com/lakekeeper/lakekeeper/commit/2e8aea51a438b38c7369d21f35279bd8ccdb9ea8))
* **postgres:** apply pg_acquire_timeout to all pool initializations ([#1744](https://github.com/lakekeeper/lakekeeper/issues/1744)) ([3af2055](https://github.com/lakekeeper/lakekeeper/commit/3af2055c19f4e54db4bd90ec852dcef27d63eb64))
* **storage:** harden STS/CEL credential policies against path injection ([#1740](https://github.com/lakekeeper/lakekeeper/issues/1740)) ([8531e7b](https://github.com/lakekeeper/lakekeeper/commit/8531e7b210a7e953749ff180f780a767efba6fbb))


### Miscellaneous Chores

* **docs:** Update Cedarschema ([cf796f6](https://github.com/lakekeeper/lakekeeper/commit/cf796f6de006fcd2f110b5bc384befa6e27f0a93))

## [0.12.1](https://github.com/lakekeeper/lakekeeper/compare/v0.12.0...v0.12.1) (2026-05-04)


### Features

* **audit:** include inner check tuples and decisions in introspect_permission audit logs ([#1697](https://github.com/lakekeeper/lakekeeper/issues/1697)) ([154be89](https://github.com/lakekeeper/lakekeeper/commit/154be89e85cc8dbee67182ab686ff6fcd757790b))
* **authz:** add data-plane Select action for views ([#1721](https://github.com/lakekeeper/lakekeeper/issues/1721)) ([58aaaca](https://github.com/lakekeeper/lakekeeper/commit/58aaacad3b67a71fe07b1c0cd8f19d8a606e2c91))
* **authz:** add RequireServerActionError variant to AuthZError ([#1719](https://github.com/lakekeeper/lakekeeper/issues/1719)) ([55eb67e](https://github.com/lakekeeper/lakekeeper/commit/55eb67ef3c0dbc043d81bc2a0c6b5dc5be71b909))
* **authz:** expose resolve_principal for downstream API-to-authz UserOrRole conversion ([#1703](https://github.com/lakekeeper/lakekeeper/issues/1703)) ([511fdf2](https://github.com/lakekeeper/lakekeeper/commit/511fdf2b47cba311162e5f0a84d609921d13fe3a))
* **authz:** rebuild and reconcile OpenFGA hierarchy tuples from catalog ([#1731](https://github.com/lakekeeper/lakekeeper/issues/1731)) ([551949f](https://github.com/lakekeeper/lakekeeper/commit/551949f01bd1c9ba8a34b8ed265a92e798d7738f))
* **authz:** support switching to OpenFGA via reconcile + reopen-bootstrap ([#1733](https://github.com/lakekeeper/lakekeeper/issues/1733)) ([c5352a1](https://github.com/lakekeeper/lakekeeper/commit/c5352a187391a498bee83429feb16f72c3153682))
* Extend Server Info with console information and commit SHAs ([#1725](https://github.com/lakekeeper/lakekeeper/issues/1725)) ([d47fd55](https://github.com/lakekeeper/lakekeeper/commit/d47fd55dc1cbe25e878a018aa92e1592b12102d7))
* Instance Admins ([#1716](https://github.com/lakekeeper/lakekeeper/issues/1716)) ([22d7602](https://github.com/lakekeeper/lakekeeper/commit/22d7602f7940babf1386f6abecaffd7aadd63ee6))
* **opa-bridge:** allow CreateViewWithSelectFromColumns on views so view-on-view queries pass the run-as-owner check ([#1712](https://github.com/lakekeeper/lakekeeper/issues/1712)) ([63d4020](https://github.com/lakekeeper/lakekeeper/commit/63d4020b783006f153f4d27d21655ae908093af5))
* **opa-bridge:** Support "ADD_FILES" trino operation ([199e7a2](https://github.com/lakekeeper/lakekeeper/commit/199e7a2d3bdcbc7bdfa61e1d07ec866d643a0882))
* **perf:** add warehouse/namespace broad-access fast path to Trino OPA batch ([#1727](https://github.com/lakekeeper/lakekeeper/issues/1727)) ([5483b69](https://github.com/lakekeeper/lakekeeper/commit/5483b69b1158789cddbebb9dfb876e75458796fd))
* protect immutable table properties (encryption.key-id) during commits ([#1700](https://github.com/lakekeeper/lakekeeper/issues/1700)) ([d2e7787](https://github.com/lakekeeper/lakekeeper/commit/d2e778760e5bfd6ba3e0d69e49adb01a2f47d987))
* reject case variants of protected view properties ([#1724](https://github.com/lakekeeper/lakekeeper/issues/1724)) ([9edf577](https://github.com/lakekeeper/lakekeeper/commit/9edf5777f8a1970d3e62da8774794f1a3e888d34))
* **storage:** drop opendal, validate vended creds via lakekeeper_io ([#1737](https://github.com/lakekeeper/lakekeeper/issues/1737)) ([62add79](https://github.com/lakekeeper/lakekeeper/commit/62add79da1b115c4f4a7aface08ca304ceb0f399))
* Validation for referenced-by parameter for trusted engines merged ([#1647](https://github.com/lakekeeper/lakekeeper/issues/1647)) ([ac0d70e](https://github.com/lakekeeper/lakekeeper/commit/ac0d70e1488e170a79f7dc9f150bacbec6ef9171))


### Bug Fixes

* Add webpki_root_certs to S3 Client, ubi native certs ([#1720](https://github.com/lakekeeper/lakekeeper/issues/1720)) ([8fec273](https://github.com/lakekeeper/lakekeeper/commit/8fec27375cdddbc725ffa13e73f549239ba05594))
* allow renaming tables to a different case of their own name ([7c26309](https://github.com/lakekeeper/lakekeeper/commit/7c263091f255b75ed5d66024b5bc6b29ef553508))
* **authz:** collapse user == actor to None in authz batch wrapper ([#1715](https://github.com/lakekeeper/lakekeeper/issues/1715)) ([bd6507d](https://github.com/lakekeeper/lakekeeper/commit/bd6507dfd20d4441f84228251ee54aec6227922f))
* **opa-bridge:** add ReadSystemInformation rule and trim admin user entries ([e251740](https://github.com/lakekeeper/lakekeeper/commit/e25174065b41846968c24b30ca3d448a57f23bed))
* pin gcloud-storage/gcloud-auth to ~1.2 to prevent reqwest-middleware version conflict ([#1701](https://github.com/lakekeeper/lakekeeper/issues/1701)) ([a3cfa87](https://github.com/lakekeeper/lakekeeper/commit/a3cfa87bf2f411b235a11e40c6494660e450585f))
* return caller's case from namespace lookups, canonical from id lookups ([7c26309](https://github.com/lakekeeper/lakekeeper/commit/7c263091f255b75ed5d66024b5bc6b29ef553508))
* **storage/adls:** remove the actual matched SAS token key, not the prefix ([76a091b](https://github.com/lakekeeper/lakekeeper/commit/76a091b9b01ba507cc448a56241d54f526c19a14))
* **ui:** Fix base url trailing slash - 0.13.15 ([#1729](https://github.com/lakekeeper/lakekeeper/issues/1729)) ([a5cc2c6](https://github.com/lakekeeper/lakekeeper/commit/a5cc2c6f16372fef9f856509af1bc28bdf0e39fd))
* **ui:** Fix UI Authentication due to Vite 8 changes ([#1723](https://github.com/lakekeeper/lakekeeper/issues/1723)) ([e2e8502](https://github.com/lakekeeper/lakekeeper/commit/e2e8502ad000dc3b042751fca5d7cad7d189bff2))
* **ui:** pass warehouse-name to TablePreview to fix stale name after rename ([d2c7cef](https://github.com/lakekeeper/lakekeeper/commit/d2c7cef5fe95acd0d179b88a2740c82a8db6201c))
* **ui:** wipe persisted state on fresh bootstrap, detach LoQE catalog on warehouse rename ([e12ae4e](https://github.com/lakekeeper/lakekeeper/commit/e12ae4eef2b75576329322977b224ace1306f4ac))


### Documentation

* document case sensitivity design and fix case-only rename conflict ([7c26309](https://github.com/lakekeeper/lakekeeper/commit/7c263091f255b75ed5d66024b5bc6b29ef553508))
* Fluss example ([#1688](https://github.com/lakekeeper/lakekeeper/issues/1688)) ([6f5a52a](https://github.com/lakekeeper/lakekeeper/commit/6f5a52aa2f4edf15af027e97db9e41bb2678d8ce))
* support deploying into a custom Postgres schema ([#1714](https://github.com/lakekeeper/lakekeeper/issues/1714)) ([fcab053](https://github.com/lakekeeper/lakekeeper/commit/fcab053eef0edb1799b5b25ea8721c84c33bb457))


### Miscellaneous Chores

* Add AGENTS.md ([46870c5](https://github.com/lakekeeper/lakekeeper/commit/46870c5569ef3cac6c1588875238110430290f50))
* **ci:** pin actions to SHA, add cargo-machete, nightly toolchain, MSRV 1.92 ([#1705](https://github.com/lakekeeper/lakekeeper/issues/1705)) ([87a11d5](https://github.com/lakekeeper/lakekeeper/commit/87a11d5045c32ddd291b22af88794e7b9290784a))
* **deps:** bump iceberg-rust, adopt iceberg-storage-opendal split ([#1736](https://github.com/lakekeeper/lakekeeper/issues/1736)) ([ed96701](https://github.com/lakekeeper/lakekeeper/commit/ed967015b9471f1e2a6a604cccb07db02cfbcf9d))
* **deps:** bump rustls-webpki 0.103 to 0.103.12 for RUSTSEC-2026-0098 ([#1713](https://github.com/lakekeeper/lakekeeper/issues/1713)) ([d1f797d](https://github.com/lakekeeper/lakekeeper/commit/d1f797db28c396eb42fe9f412e2d71a545428f74))
* **docs:** 0.12 docs ([63bbcff](https://github.com/lakekeeper/lakekeeper/commit/63bbcffa7d2596a5308dcae8f1fa92d1a9654550))
* **docs:** Improve `get_metadata` vs `select` docs ([7b84288](https://github.com/lakekeeper/lakekeeper/commit/7b8428896404cbd7a2ac83d667b601f7ac4e500b))
* **docs:** Improve Instance Admin docs ([8674abb](https://github.com/lakekeeper/lakekeeper/commit/8674abbb3634e1501af561804aa7ce35d0e6f78d))
* **docs:** Update numbers ([973d7a9](https://github.com/lakekeeper/lakekeeper/commit/973d7a97ab46383f995342d78440e145a4196a05))
* Make LakekeeperStorage dyn-Compatible ([#1728](https://github.com/lakekeeper/lakekeeper/issues/1728)) ([966675d](https://github.com/lakekeeper/lakekeeper/commit/966675d29b7152f815d0f19f7d417e9f0049a77e))
* return standartized NoSuchWarehouseException for warehouse-not-found errors ([#1702](https://github.com/lakekeeper/lakekeeper/issues/1702)) ([3ac0fa8](https://github.com/lakekeeper/lakekeeper/commit/3ac0fa80c18586ba62abae50991fa5f24bb4df5f))
* **ui:** Compress files ([#1738](https://github.com/lakekeeper/lakekeeper/issues/1738)) ([0368cdc](https://github.com/lakekeeper/lakekeeper/commit/0368cdc19d79ea0713fb086f835bf0b64128f002))

## [0.12.0](https://github.com/lakekeeper/lakekeeper/compare/v0.11.2...v0.12.0) (2026-04-01)


### ⚠ BREAKING CHANGES

* unify cache metrics under shared names with cache_type label ([#1641](https://github.com/lakekeeper/lakekeeper/issues/1641))
* Use structured log format that uses objects as log values

### Features

* Add audit event handler ([b77c687](https://github.com/lakekeeper/lakekeeper/commit/b77c68740a67221669acaa122742b3912d48aeb5))
* Add AuthorizerValidationFailed Error ([#1624](https://github.com/lakekeeper/lakekeeper/issues/1624)) ([add0654](https://github.com/lakekeeper/lakekeeper/commit/add06545a0215f3786195a386252447c6c5a9a90))
* Add Configuration of TrustedEngines and add to Request Metadata ([#1629](https://github.com/lakekeeper/lakekeeper/issues/1629)) ([83317c2](https://github.com/lakekeeper/lakekeeper/commit/83317c2ec9f7632bf81e64da4fa41720d17027e2))
* Add FileInfo to `LakekeeperStorage::list` ([#1605](https://github.com/lakekeeper/lakekeeper/issues/1605)) ([e96afc0](https://github.com/lakekeeper/lakekeeper/commit/e96afc004a1e72ec0f3ffff50ba4176a084763de))
* Add in-memory Roles Cache ([#1623](https://github.com/lakekeeper/lakekeeper/issues/1623)) ([add0654](https://github.com/lakekeeper/lakekeeper/commit/add06545a0215f3786195a386252447c6c5a9a90))
* Add non-productive debug option to log authorization header ([#1613](https://github.com/lakekeeper/lakekeeper/issues/1613)) ([aff61ba](https://github.com/lakekeeper/lakekeeper/commit/aff61ba588a0623918046437d1ca3b2e7a26cbb7))
* add OPA batch optimization for Lakekeeper-managed catalogs ([#1674](https://github.com/lakekeeper/lakekeeper/issues/1674)) ([a8045ed](https://github.com/lakekeeper/lakekeeper/commit/a8045edde7c26fa182f1d8c3fef8d9f36e89e08a))
* add resource name to Create* authorizer action contexts ([#1657](https://github.com/lakekeeper/lakekeeper/issues/1657)) ([0de3544](https://github.com/lakekeeper/lakekeeper/commit/0de354421581e9f8f29b99f7a557b6e84c9e515d))
* add role lifecycle events and improve actor serialization ([#1622](https://github.com/lakekeeper/lakekeeper/issues/1622)) ([add0654](https://github.com/lakekeeper/lakekeeper/commit/add06545a0215f3786195a386252447c6c5a9a90))
* Adds max_request_body_size and max_request_time configuration variables ([#1583](https://github.com/lakekeeper/lakekeeper/issues/1583)) ([bbdf892](https://github.com/lakekeeper/lakekeeper/commit/bbdf89201bfa6a08ab1b24e0c48eae1206f319cc))
* **authz:** add Trino custom rule extension point and configurable admin users ([47fcb6a](https://github.com/lakekeeper/lakekeeper/commit/47fcb6ad2482f545a9ecb20931fcb25f8774ee88))
* Configurable STS Endpoint ([#1653](https://github.com/lakekeeper/lakekeeper/issues/1653)) ([40b41d4](https://github.com/lakekeeper/lakekeeper/commit/40b41d4a397268f9ae9c9931a175768fb939e6a5))
* Customization Option for Storage Layout ([#1615](https://github.com/lakekeeper/lakekeeper/issues/1615)) ([ed970ca](https://github.com/lakekeeper/lakekeeper/commit/ed970ca233144f7bb7718ee4454a2414a08951d4))
* **docs:** Add documentation for Logging ([b77c687](https://github.com/lakekeeper/lakekeeper/commit/b77c68740a67221669acaa122742b3912d48aeb5))
* extend OPA bridge with admin users, system schema handling, and context forwarding ([#1662](https://github.com/lakekeeper/lakekeeper/issues/1662)) ([40ef2e9](https://github.com/lakekeeper/lakekeeper/commit/40ef2e968eacbc81242accd3c512311b6822b738))
* Fallback subject claims ([#1646](https://github.com/lakekeeper/lakekeeper/issues/1646)) ([09ff52e](https://github.com/lakekeeper/lakekeeper/commit/09ff52e3fa3eb412920336f5c24a62079a420b64))
* Idempotency Keys ([#1671](https://github.com/lakekeeper/lakekeeper/issues/1671)) ([6bba368](https://github.com/lakekeeper/lakekeeper/commit/6bba368793eb3c8fcf2a61ba9ddd1bba2d1268a6))
* Improve action logs in audit ([#1610](https://github.com/lakekeeper/lakekeeper/issues/1610)) ([e3c1c97](https://github.com/lakekeeper/lakekeeper/commit/e3c1c97cdec6cc4ce531deaaa0df9a37aa98256e))
* Improve list namespaces, tables and views query performance ([#1618](https://github.com/lakekeeper/lakekeeper/issues/1618)) ([49efe9c](https://github.com/lakekeeper/lakekeeper/commit/49efe9c0c6eb1f50f20b0fc1930be821ada0f3c7))
* Improve StorageLayout and remove inner API from docs. Add validation for StorageLayouts ([#1628](https://github.com/lakekeeper/lakekeeper/issues/1628)) ([0f34f8d](https://github.com/lakekeeper/lakekeeper/commit/0f34f8dff03b3e81f24bd2c862ba0bd80c3f1ce6))
* include S3 multipart upload actions in STS session policy ([#1652](https://github.com/lakekeeper/lakekeeper/issues/1652)) ([0664778](https://github.com/lakekeeper/lakekeeper/commit/06647780b75d181be726d0b6d39836d2bcd84ab9))
* include storage credential type in GetWarehouseResponse ([#1668](https://github.com/lakekeeper/lakekeeper/issues/1668)) ([7ca148f](https://github.com/lakekeeper/lakekeeper/commit/7ca148ff140cb62eb2fd2dd4a8ccc9d890f0dec8))
* Interior Mutability for EventDispatcher ([#1649](https://github.com/lakekeeper/lakekeeper/issues/1649)) ([7589b17](https://github.com/lakekeeper/lakekeeper/commit/7589b1783690bb2c62c02b610dc5b6a355ce62d5))
* Introduce Authorization events with exactly once per API-Call guarantee ([b77c687](https://github.com/lakekeeper/lakekeeper/commit/b77c68740a67221669acaa122742b3912d48aeb5))
* Introduce string-based RoleIdent with provider-scoped role identifiers ([add0654](https://github.com/lakekeeper/lakekeeper/commit/add06545a0215f3786195a386252447c6c5a9a90))
* Parse roles from tokens into identifiers ([#1625](https://github.com/lakekeeper/lakekeeper/issues/1625)) ([add0654](https://github.com/lakekeeper/lakekeeper/commit/add06545a0215f3786195a386252447c6c5a9a90))
* Parsing referenced-by query parameter ([#1627](https://github.com/lakekeeper/lakekeeper/issues/1627)) ([87c078f](https://github.com/lakekeeper/lakekeeper/commit/87c078f638d5db6c4b69f17aba74e375f0b97b79))
* Reduce memory footprint by switching to jemalloc from ptmalloc ([0eaeedc](https://github.com/lakekeeper/lakekeeper/commit/0eaeedc8411120f18ec9229b4dd08c36dd294d23))
* Role Assignment Store & Cache ([#1638](https://github.com/lakekeeper/lakekeeper/issues/1638)) ([cc0d6f8](https://github.com/lakekeeper/lakekeeper/commit/cc0d6f8b2e1aa36676cc41580c30319b7d63b20e))
* Spark 4 Integration Tests ([daa7947](https://github.com/lakekeeper/lakekeeper/commit/daa7947333097b25e09a91281a6057d334db599c))
* Support V3 Variant Datatype ([daa7947](https://github.com/lakekeeper/lakekeeper/commit/daa7947333097b25e09a91281a6057d334db599c))
* Tokio Metrics ([#1664](https://github.com/lakekeeper/lakekeeper/issues/1664)) ([294dbbf](https://github.com/lakekeeper/lakekeeper/commit/294dbbf066bb335c6552220e64aa4598dc14cbb7))
* **ui:** Add branch operations: create, rename, delete, rollback, and fast-forward ([66e768e](https://github.com/lakekeeper/lakekeeper/commit/66e768ee630804d04f4274922985d8a2ee32aad2))
* **ui:** Add branch operations: create, rename, delete, rollback, and fast-forward ([66e768e](https://github.com/lakekeeper/lakekeeper/commit/66e768ee630804d04f4274922985d8a2ee32aad2))
* **ui:** add community action cards (Star, Contribute, Share on LinkedIn) to Home page ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* **ui:** add HomeStatistics dashboard with project/warehouse/table/view counts and API calls area chart ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* **ui:** Add Properties Dialog for editing table/view/namespace properties ([66e768e](https://github.com/lakekeeper/lakekeeper/commit/66e768ee630804d04f4274922985d8a2ee32aad2))
* **ui:** add WarehouseStatistics tab with D3 stacked area charts and server-side filtering ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* **ui:** move GitHub stars to AppBar linked to repository ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* **ui:** pass storageLayout prop to NamespaceTables and NamespaceViews ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* **ui:** Redesign branch visualization snapshot detail panel with card layout ([66e768e](https://github.com/lakekeeper/lakekeeper/commit/66e768ee630804d04f4274922985d8a2ee32aad2))
* **ui:** update Contributing section in README to point to shared CONTRIBUTING.md ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* unify cache metrics under shared names with cache_type label ([#1641](https://github.com/lakekeeper/lakekeeper/issues/1641)) ([894c01e](https://github.com/lakekeeper/lakekeeper/commit/894c01eb445ac9fc6759e021487f49f849fd4b36))
* Update Console to a78db64 ([#1611](https://github.com/lakekeeper/lakekeeper/issues/1611)) ([26040ce](https://github.com/lakekeeper/lakekeeper/commit/26040ce30e20ebe0548a22d56908ab97f1b66dc2))
* Update UI - Add Local Query Engine with memory Management ([#1621](https://github.com/lakekeeper/lakekeeper/issues/1621)) ([1aff402](https://github.com/lakekeeper/lakekeeper/commit/1aff402454b4095f06e4a1ab287d33f1ba6f2d21))
* Update UI - Add Storage Layout configuration ([#1634](https://github.com/lakekeeper/lakekeeper/issues/1634)) ([3c6e351](https://github.com/lakekeeper/lakekeeper/commit/3c6e351d8dab1eb4b5c1a9caad52785ab2aa70b8))
* Use structured log format that uses objects as log values ([b77c687](https://github.com/lakekeeper/lakekeeper/commit/b77c68740a67221669acaa122742b3912d48aeb5))


### Bug Fixes

* Allow Storage Profile region update if S3 endpoint is set ([#1678](https://github.com/lakekeeper/lakekeeper/issues/1678)) ([4e7db35](https://github.com/lakekeeper/lakekeeper/commit/4e7db3534092b6c2a6d271f561ede390c1cbecc9))
* bump aws-lc-sys to 0.38.0 to patch GHSA-vw5v-4f2q-w9xf ([#1644](https://github.com/lakekeeper/lakekeeper/issues/1644)) ([e5e2d64](https://github.com/lakekeeper/lakekeeper/commit/e5e2d649a5a3c8cfdd67337efd226d0b5e8d11b0))
* **ci:** Pin botocore & s3fs Versions ([#1603](https://github.com/lakekeeper/lakekeeper/issues/1603)) ([735ee8c](https://github.com/lakekeeper/lakekeeper/commit/735ee8c24afc145124e98a2d82ab6f5118f236ec))
* **docs:** Add missing `TOKEN_TYPE` config for Google IdP ([de24e13](https://github.com/lakekeeper/lakekeeper/commit/de24e13e26edf0887e9d93f3e4e9f9d2d89b4de9))
* **docs:** Cedarschema download link ([0808a66](https://github.com/lakekeeper/lakekeeper/commit/0808a6682eedc2082b0d7361270bd3d2a91b63f5))
* **docs:** linebreaks for Cedar configuration ([aef6020](https://github.com/lakekeeper/lakekeeper/commit/aef6020492df4df9886f24b96b0f8dea332d5029))
* list_tabulars returning duplicate pagination results ([#1682](https://github.com/lakekeeper/lakekeeper/issues/1682)) ([#1684](https://github.com/lakekeeper/lakekeeper/issues/1684)) ([379a0f7](https://github.com/lakekeeper/lakekeeper/commit/379a0f7b8a62f6a4d1f18dd927720168b6419b7a))
* rename S3 credential fields to drop aws_ prefix, add alias for backwards compatibility ([#1685](https://github.com/lakekeeper/lakekeeper/issues/1685)) ([c803c0d](https://github.com/lakekeeper/lakekeeper/commit/c803c0d13ca4f459c0afd16963615a7b2ec22a9b))
* S3 identity cache memory leak ([0eaeedc](https://github.com/lakekeeper/lakekeeper/commit/0eaeedc8411120f18ec9229b4dd08c36dd294d23))
* **security:** update crypto dependencies to patch CVE in aws-lc-sys, rustls-webpki ([#1672](https://github.com/lakekeeper/lakekeeper/issues/1672)) ([8f8e4de](https://github.com/lakekeeper/lakekeeper/commit/8f8e4de24654dd9935cd06ac178b88e3b71126d9))
* **ui:** Better Safari support, Add Task Log Cleanup configuration ([#1593](https://github.com/lakekeeper/lakekeeper/issues/1593)) ([4738d4a](https://github.com/lakekeeper/lakekeeper/commit/4738d4a925f43fd7bcd51bb623e1d4c98e91c266))
* **ui:** remove deprecated GitHub stats chips, quick access cards, and routeToRoles from Home ([ba5c0b1](https://github.com/lakekeeper/lakekeeper/commit/ba5c0b187d2e888daf183197dd4964159e82dcf4))
* update lz4_flex to 0.12.1 to patch memory leak vulnerability (GHSA-vvp9-7p8x-rfvv) ([#1665](https://github.com/lakekeeper/lakekeeper/issues/1665)) ([913ebd2](https://github.com/lakekeeper/lakekeeper/commit/913ebd23b47da231e0ebe47f831cc4c53884dd91))


### Miscellaneous Chores

* add monitoring documentation ([#1648](https://github.com/lakekeeper/lakekeeper/issues/1648)) ([c7174ad](https://github.com/lakekeeper/lakekeeper/commit/c7174adfb604f6b9d35ae6094e197f5b2333260f))
* Bump node to 24 (LTS), UI 1c6a3bb ([#1660](https://github.com/lakekeeper/lakekeeper/issues/1660)) ([3e91f6e](https://github.com/lakekeeper/lakekeeper/commit/3e91f6ed3649effc5acaf547937ead096b554bda))
* **ci:** Use LAKEKEEPER_TEST prefix for AWS variables ([#1679](https://github.com/lakekeeper/lakekeeper/issues/1679)) ([31ef80a](https://github.com/lakekeeper/lakekeeper/commit/31ef80a501dd13afbbe43967f5eb9cc16cc573ec))
* **deps:** Add cargo-deny with License checker ([#1580](https://github.com/lakekeeper/lakekeeper/issues/1580)) ([b1cdcd5](https://github.com/lakekeeper/lakekeeper/commit/b1cdcd51f715a24f8a258879e10f6e8a8c49ce41))
* **deps:** update rust crate bytes to v1.11.1 [security] ([#1597](https://github.com/lakekeeper/lakekeeper/issues/1597)) ([0ec6a00](https://github.com/lakekeeper/lakekeeper/commit/0ec6a008f674b8dca87a1ed813e345b9973e1a57))
* **deps:** update rust crate jsonwebtoken to v10.3.0 [security] ([#1598](https://github.com/lakekeeper/lakekeeper/issues/1598)) ([93bd887](https://github.com/lakekeeper/lakekeeper/commit/93bd887abf799fbc17d31721cb216ee3628780c0))
* **deps:** update rust crate time to v0.3.47 [security] ([#1600](https://github.com/lakekeeper/lakekeeper/issues/1600)) ([bc994e5](https://github.com/lakekeeper/lakekeeper/commit/bc994e542f108fc9a502ff92d7365d9723761c10))
* **docs:** Add Lakekeeper Plus license configuration ([#1595](https://github.com/lakekeeper/lakekeeper/issues/1595)) ([239dc5d](https://github.com/lakekeeper/lakekeeper/commit/239dc5d97b312dfedbf1d9eaef4288e5234e5625))
* **docs:** add opt-in audit event for resolved role assignments ([20044c2](https://github.com/lakekeeper/lakekeeper/commit/20044c2c059b67f9a4d0be48655fd11f16ee4f35))
* **docs:** Cedar & Role Provider docs ([#1651](https://github.com/lakekeeper/lakekeeper/issues/1651)) ([5bf1312](https://github.com/lakekeeper/lakekeeper/commit/5bf13128dd6e3dc34fba7572caec8af3092bd0d2))
* **docs:** Cedar User Derivations Transformations ([8ba8862](https://github.com/lakekeeper/lakekeeper/commit/8ba886296666f4140ff19d30902d530cff30e429))
* **docs:** Cedar User Identity Derivations ([a86301f](https://github.com/lakekeeper/lakekeeper/commit/a86301f5c65085fead6095fe1da6c5214e18389e))
* **docs:** Clarify Cedar property value ([0a257d0](https://github.com/lakekeeper/lakekeeper/commit/0a257d0c34a418e8ec28aa88cdf3ca0193917131))
* **docs:** document Azure token v1/v2 issuer differences, fix S3 CORS headers ([527b748](https://github.com/lakekeeper/lakekeeper/commit/527b7484950bacd53c45478a1fd0a8afe42dc1f0))
* **docs:** Document Cedar global_role_ids for ParsedProperties ([6a6a5d6](https://github.com/lakekeeper/lakekeeper/commit/6a6a5d6301589e2726d0ab15478aaf8aaedb5059))
* **docs:** Fix Role-Provider heading style ([85520d1](https://github.com/lakekeeper/lakekeeper/commit/85520d1435efa599941dc71a47d5fca422621205))
* **docs:** Group Provider TOML configuration ([624abf9](https://github.com/lakekeeper/lakekeeper/commit/624abf9935dbeae5e553950fef4d1d19d167c235))
* **docs:** Improve cedar docs ([#1587](https://github.com/lakekeeper/lakekeeper/issues/1587)) ([30e04f7](https://github.com/lakekeeper/lakekeeper/commit/30e04f7c8646e0c9163c32d7ad5a1eb0f0262380))
* **events:** restructure event system service::events with clearer naming conventions ([#1602](https://github.com/lakekeeper/lakekeeper/issues/1602)) ([f6aaa45](https://github.com/lakekeeper/lakekeeper/commit/f6aaa4570cf62d54943581e7a00b9f882d9c992d))
* **hooks:** restructure EndpointHook to use event structs ([#1601](https://github.com/lakekeeper/lakekeeper/issues/1601)) ([7db8da6](https://github.com/lakekeeper/lakekeeper/commit/7db8da6eb001979f7bf4d3c1cf1e9e21ad2250e5))
* **opa-bridge:** Add CreateViewWithSelectFromColumns permissions based on "read_data" of underlying table ([#1594](https://github.com/lakekeeper/lakekeeper/issues/1594)) ([c378f6e](https://github.com/lakekeeper/lakekeeper/commit/c378f6e69f0e11e56d992c32b3939e73a4ed0ef0))
* **opa:** Format policies, strict checking in CI ([#1666](https://github.com/lakekeeper/lakekeeper/issues/1666)) ([155b4ae](https://github.com/lakekeeper/lakekeeper/commit/155b4ae90dc00a0102bb3f355371a358b97f7aad))
* **test:** Extend tests for v2 to v3 migration with data ([#1691](https://github.com/lakekeeper/lakekeeper/issues/1691)) ([d926bbf](https://github.com/lakekeeper/lakekeeper/commit/d926bbfc7351934f15a96f370a0d0c1b3b9f631b))
* **ui:** Update UI to 0.13.2 ([#1686](https://github.com/lakekeeper/lakekeeper/issues/1686)) ([1d79d98](https://github.com/lakekeeper/lakekeeper/commit/1d79d98a8079e7573945ff522acedcfb0ab6cd2b))

## [0.11.2](https://github.com/lakekeeper/lakekeeper/compare/v0.11.1...v0.11.2) (2026-01-29)


### Features

* Add configuration option to extract roles from tokens ([#1574](https://github.com/lakekeeper/lakekeeper/issues/1574)) ([bcc9103](https://github.com/lakekeeper/lakekeeper/commit/bcc9103655c1b971c8eb3a7fb3d6e580b3bba77f))
* Add DurationVisitors for serde for modular serialization and deserialization  ([#1575](https://github.com/lakekeeper/lakekeeper/issues/1575)) ([354f83f](https://github.com/lakekeeper/lakekeeper/commit/354f83fb11dad14a39335772fc7eed0d45456bdb))
* Add Task Log Cleanup Queue ([#1565](https://github.com/lakekeeper/lakekeeper/issues/1565)) ([d16d07c](https://github.com/lakekeeper/lakekeeper/commit/d16d07c06c6459c84e20d59bd7c04ab6a918640b))
* Update UI to 0.11.3 - Remember Tab on page reload ([ad1ec88](https://github.com/lakekeeper/lakekeeper/commit/ad1ec8801133814e935d9db363f7c8eba44ece4f))


### Bug Fixes

* Remove explicit schema qualification and update developer guide ([#1564](https://github.com/lakekeeper/lakekeeper/issues/1564)) ([b5f7cc9](https://github.com/lakekeeper/lakekeeper/commit/b5f7cc919c8102081453b2b627242647ad8a20c1))
* **ui:** enable_permissions should be true for all authorizers except AllowAll ([5abb3ba](https://github.com/lakekeeper/lakekeeper/commit/5abb3badf425aa8f516f007f11d05a2f961b9c12))
* Update UI to 0.11.2 - fix DuckDB Initialization ([#1578](https://github.com/lakekeeper/lakekeeper/issues/1578)) ([c4d3ad1](https://github.com/lakekeeper/lakekeeper/commit/c4d3ad16bf7c8dc84f17b503fab435095d463f0f))


### Miscellaneous Chores

* **docs:** Fix Cedar debug config table in docs ([26cf69d](https://github.com/lakekeeper/lakekeeper/commit/26cf69d0d2af606700e1580338b727ca380d8190))
* **docs:** Improve Cloudflare R2 region docs ([2e914f5](https://github.com/lakekeeper/lakekeeper/commit/2e914f5e04380e802c8d1c02d6b799daad466b69))
* **docs:** Update Management OpenAPI (plus) ([cdf8772](https://github.com/lakekeeper/lakekeeper/commit/cdf87722d80b66854764cc9e6eb4f88f34a9c7c9))
* Update lakekeeper.cedarschema ([db5303c](https://github.com/lakekeeper/lakekeeper/commit/db5303c2c68cbe5896d7c2405e3bdfa33adbf378))

## [0.11.1](https://github.com/lakekeeper/lakekeeper/compare/v0.11.0...v0.11.1) (2026-01-06)


### Features

* add configurable log formatting and database connection logging ([#1557](https://github.com/lakekeeper/lakekeeper/issues/1557)) ([1d638e8](https://github.com/lakekeeper/lakekeeper/commit/1d638e8dac18d68629ba35434db8e8205a181522))


### Bug Fixes

* Remove dependency on unmaintained libraries (paste, fxhash, derivative) ([f85128c](https://github.com/lakekeeper/lakekeeper/commit/f85128c347800505ad4c9e9f1084394085e0c608))
* Update OpenFGA Client to 0.5.1 (retry after ModelWrite) ([f85128c](https://github.com/lakekeeper/lakekeeper/commit/f85128c347800505ad4c9e9f1084394085e0c608))
* Update rsa to 0.9.10 to avoid potential panic ([836c2ec](https://github.com/lakekeeper/lakekeeper/commit/836c2ec56df03b60eba09287617fc652df9c2737))


### Miscellaneous Chores

* **dep:** Update UI to v0.11.1 ([836c2ec](https://github.com/lakekeeper/lakekeeper/commit/836c2ec56df03b60eba09287617fc652df9c2737))
* **docs:** Add 0.11 docs section ([02b421a](https://github.com/lakekeeper/lakekeeper/commit/02b421a4990bce5437af1527ecd6adc59f20a126))
* **docs:** Fix DuckDB WASM Bullets ([f74ef80](https://github.com/lakekeeper/lakekeeper/commit/f74ef808b6d3ffa81f6949e2b167781b8f807eaf))
* **docs:** Improve S3 CORS guide ([205ae0b](https://github.com/lakekeeper/lakekeeper/commit/205ae0be3a6bb20ad704ce5cdcbc7cadfee38507))
* **docs:** Update Odometer ([f85128c](https://github.com/lakekeeper/lakekeeper/commit/f85128c347800505ad4c9e9f1084394085e0c608))
* OPA Use catalog config Endpoint to get warehouse id ([#1558](https://github.com/lakekeeper/lakekeeper/issues/1558)) ([847ad13](https://github.com/lakekeeper/lakekeeper/commit/847ad13577643ed032be7d541ed695f02be1dc65))

## [0.11.0](https://github.com/lakekeeper/lakekeeper/compare/v0.10.3...v0.11.0) (2026-01-01)


### ⚠ BREAKING CHANGES

* Default to S3 `vended-credentials` instead of `remote-signing` if clients don't specify access delegation header
* **ci:** Use gnu instead of musl for ARM images ([#1508](https://github.com/lakekeeper/lakekeeper/issues/1508))
* Remove "name" filter in `ListRolesQuery`. Use more efficient search instead
* Deprecate Deprecate /permissions/.../actions Endpoints
* remove deprecated undrop_tabular and project_by_id endpoints
* Deprecate `id` in favor of `warehouse_id` in `GetWarehouseResponse`
* Require warehouse-id in the permissions/check API also for namespace-ids

### Features

* Add /authorizer-actions API ([53a0e4a](https://github.com/lakekeeper/lakekeeper/commit/53a0e4a6ee572ef8bf47cdc4be8067efede9a15c))
* add authorization-independent /actions endpoints ([25d777b](https://github.com/lakekeeper/lakekeeper/commit/25d777b74861046da04b186141db5ba762000738))
* Add etag method to `CommitTableResponse` ([#1530](https://github.com/lakekeeper/lakekeeper/issues/1530)) ([26353ec](https://github.com/lakekeeper/lakekeeper/commit/26353ecb8c57e6c8f8890557b876afd3186f590b))
* Add ETag to responses and evaluate If-None-Match Header ([#1509](https://github.com/lakekeeper/lakekeeper/issues/1509)) ([dcaac70](https://github.com/lakekeeper/lakekeeper/commit/dcaac70f9803983eea3d1924885a3529aecb4dc7))
* add GET /actions endpoints for all entity types (server, projects, warehouses, namespaces, tables, views, roles, users) ([25d777b](https://github.com/lakekeeper/lakekeeper/commit/25d777b74861046da04b186141db5ba762000738))
* Add properties & protection to AuthZ Info ([#1492](https://github.com/lakekeeper/lakekeeper/issues/1492)) ([e47a018](https://github.com/lakekeeper/lakekeeper/commit/e47a018c3c147e89108a0747a9f55d05f1e61aeb))
* Add separate permission to get Endpoint Statistics ([0b6ea38](https://github.com/lakekeeper/lakekeeper/commit/0b6ea38cc731203d7170b7eced99ffd15d8aa1ef))
* Add separate permission to set Warehouse Protection ([0b6ea38](https://github.com/lakekeeper/lakekeeper/commit/0b6ea38cc731203d7170b7eced99ffd15d8aa1ef))
* Add source system & source ID fields to Roles ([ca9153b](https://github.com/lakekeeper/lakekeeper/commit/ca9153b3a98ecf2d80dcd87ab19a6bdf96de48a4))
* Add storage profile-level credential control flags ([#1518](https://github.com/lakekeeper/lakekeeper/issues/1518)) ([1b69424](https://github.com/lakekeeper/lakekeeper/commit/1b694249fde87633f07279b653701aa74cf29764))
* add support for legacy md5 checksum ([#1551](https://github.com/lakekeeper/lakekeeper/issues/1551)) ([7dc818e](https://github.com/lakekeeper/lakekeeper/commit/7dc818eb40270c20dea0a0552d0b80a5364da03c))
* Add support for unmanaged Catalogs to trino OPA bridge ([#1542](https://github.com/lakekeeper/lakekeeper/issues/1542)) ([a67a87e](https://github.com/lakekeeper/lakekeeper/commit/a67a87e5355083bc072699e21e3a3819b3304ff6))
* Add Warehouse Cache to reduce DB requests ([443548a](https://github.com/lakekeeper/lakekeeper/commit/443548a518165c6d175a5f929531e4fe49e9ed5b))
* Allow Authorizers to use Table & Namespace properties ([#1544](https://github.com/lakekeeper/lakekeeper/issues/1544)) ([8c00f6e](https://github.com/lakekeeper/lakekeeper/commit/8c00f6ef0ad81783e891bdbd67642ebe2fd8b125))
* Allow x-user-agent header ([#1453](https://github.com/lakekeeper/lakekeeper/issues/1453)) ([727f5b5](https://github.com/lakekeeper/lakekeeper/commit/727f5b554005fdf51ccb3e611bc2539cdcfef483))
* Apply sts tags also to Lakekeeper io operations ([77bb206](https://github.com/lakekeeper/lakekeeper/commit/77bb20691001f3cb3f383b0e928d517be1943d49))
* Authorizer independant permission batch-check endpoint ([#1529](https://github.com/lakekeeper/lakekeeper/issues/1529)) ([fed6b4a](https://github.com/lakekeeper/lakekeeper/commit/fed6b4ace7f81be65fcb37e95773068a8a6c95ec))
* AuthZ Server and Project Ops ([#1471](https://github.com/lakekeeper/lakekeeper/issues/1471)) ([9ef02d1](https://github.com/lakekeeper/lakekeeper/commit/9ef02d168c6c9937a34a60e2f91dbf6a19d97c54))
* Cache for Storage Secrets ([#1485](https://github.com/lakekeeper/lakekeeper/issues/1485)) ([505f8c4](https://github.com/lakekeeper/lakekeeper/commit/505f8c4ae7b81e3ac4de0623ae34a435b1b0bb10))
* Caching Short-Term-Credentials (STC) ([#1459](https://github.com/lakekeeper/lakekeeper/issues/1459)) ([c338372](https://github.com/lakekeeper/lakekeeper/commit/c3383720c5c3138c36d4f0391333ebc1fe4b5905))
* Catalog returns full Namespace Hierarchy for nested Namespaces ([#1472](https://github.com/lakekeeper/lakekeeper/issues/1472)) ([2fe38bf](https://github.com/lakekeeper/lakekeeper/commit/2fe38bf1cb6fc18da1efa3de29bf63625fff012c))
* Default to S3 `vended-credentials` instead of `remote-signing` if clients don't specify access delegation header ([2eaedf6](https://github.com/lakekeeper/lakekeeper/commit/2eaedf6e68b47f2f48591635ecabe4470eadd671))
* Deprecate `id` in favor of `warehouse_id` in `GetWarehouseResponse` ([443548a](https://github.com/lakekeeper/lakekeeper/commit/443548a518165c6d175a5f929531e4fe49e9ed5b))
* Deprecate Deprecate /permissions/.../actions Endpoints ([53a0e4a](https://github.com/lakekeeper/lakekeeper/commit/53a0e4a6ee572ef8bf47cdc4be8067efede9a15c))
* Enrich Authorizer for Namespaces and Warehouses ([#1480](https://github.com/lakekeeper/lakekeeper/issues/1480)) ([f8fa500](https://github.com/lakekeeper/lakekeeper/commit/f8fa5007dfea19c5bf231c27e681ca81f2e88f85))
* Extend /actions endpoint with `for_user` parameter ([7dd4bb0](https://github.com/lakekeeper/lakekeeper/commit/7dd4bb0a14765661234ad1eb821bb8037c3e78d7))
* Extend Authorizer information for Tabulars ([#1484](https://github.com/lakekeeper/lakekeeper/issues/1484)) ([d5db102](https://github.com/lakekeeper/lakekeeper/commit/d5db10212b422b1dab41ec8b3c5e76fc258f2ddc))
* Extend ListRoles filter ([ca9153b](https://github.com/lakekeeper/lakekeeper/commit/ca9153b3a98ecf2d80dcd87ab19a6bdf96de48a4))
* Extend task system to support project-scoped tasks ([#1534](https://github.com/lakekeeper/lakekeeper/issues/1534)) ([58583a7](https://github.com/lakekeeper/lakekeeper/commit/58583a77fdfb396625531ee5cb2e9e2ceff1ae4e))
* implement action permission discovery API ([25d777b](https://github.com/lakekeeper/lakekeeper/commit/25d777b74861046da04b186141db5ba762000738))
* Improve compatibility for token refreshs ([#1546](https://github.com/lakekeeper/lakekeeper/issues/1546)) ([429f6b9](https://github.com/lakekeeper/lakekeeper/commit/429f6b9f5f87a22300672ef1facfd6c1b66c7b4f))
* Introduce AuthzWarehouseOps and AuthzNamespaceOps abstractions ([e2da40f](https://github.com/lakekeeper/lakekeeper/commit/e2da40f0251bd161c69a35effb3decc8f67b8aaa))
* Introduce CatalogWarehouseOps & CatalogNamespaceOps abstractions ([e2da40f](https://github.com/lakekeeper/lakekeeper/commit/e2da40f0251bd161c69a35effb3decc8f67b8aaa))
* Make Warehouse Cache case-insensitive ([#1473](https://github.com/lakekeeper/lakekeeper/issues/1473)) ([7d4c7d7](https://github.com/lakekeeper/lakekeeper/commit/7d4c7d7af44457b132937492fe7ecbec64dde228))
* Management endpoints now return full warehouse details after updates ([443548a](https://github.com/lakekeeper/lakekeeper/commit/443548a518165c6d175a5f929531e4fe49e9ed5b))
* Namespace Cache ([#1478](https://github.com/lakekeeper/lakekeeper/issues/1478)) ([61b03a8](https://github.com/lakekeeper/lakekeeper/commit/61b03a8fdf792126e5fd9a05b426ec4175e1293f))
* New get role Metadata Endpoint (cross-project) ([#1516](https://github.com/lakekeeper/lakekeeper/issues/1516)) ([71efc01](https://github.com/lakekeeper/lakekeeper/commit/71efc0156918e34be7205eddf10825970964e2b1))
* Require warehouse-id in the permissions/check API also for namespace-ids ([e2da40f](https://github.com/lakekeeper/lakekeeper/commit/e2da40f0251bd161c69a35effb3decc8f67b8aaa))
* Separate Namespace IncludeInList permission from CanGetMetadata ([#1491](https://github.com/lakekeeper/lakekeeper/issues/1491)) ([173ae32](https://github.com/lakekeeper/lakekeeper/commit/173ae32f5014f66fb1d93655cf88fb5889ddd669))
* Simplify Authorizer to only use `are_allowed_xxx` methods instead of `is_allowed_xxx` ([7dd4bb0](https://github.com/lakekeeper/lakekeeper/commit/7dd4bb0a14765661234ad1eb821bb8037c3e78d7))
* Support "+" as space in path identifiers, prohibit "+" in tabular & ns identifiers ([#1547](https://github.com/lakekeeper/lakekeeper/issues/1547)) ([a26b6f7](https://github.com/lakekeeper/lakekeeper/commit/a26b6f70317bf1c0c3ba30e73cd4dcd0c17b4739))
* Support Authorizers which cannot list projects ([#1481](https://github.com/lakekeeper/lakekeeper/issues/1481)) ([57663a2](https://github.com/lakekeeper/lakekeeper/commit/57663a276b4c3dd0b8f6b1367b4b0e0191c4e995))
* Table & View Ops Abstractions, Improved Error Handling ([#1454](https://github.com/lakekeeper/lakekeeper/issues/1454)) ([94996e4](https://github.com/lakekeeper/lakekeeper/commit/94996e4b17e87d510f18ae6c7e2f84b807079504))
* **ui:** Add DuckDB routes to UI router ([#1550](https://github.com/lakekeeper/lakekeeper/issues/1550)) ([dab8747](https://github.com/lakekeeper/lakekeeper/commit/dab8747398c5b52d563cd1311a582360039d6816))
* Update UI to Components ([#1549](https://github.com/lakekeeper/lakekeeper/issues/1549)) ([e4c57b1](https://github.com/lakekeeper/lakekeeper/commit/e4c57b17b8696a955b464b445d74c924df47a5d4))
* User & Role AuthZ Ops ([#1490](https://github.com/lakekeeper/lakekeeper/issues/1490)) ([1759290](https://github.com/lakekeeper/lakekeeper/commit/1759290e034ae9d997d56dc482f671e32edd34e6))
* Version based Warehouse Cache ([#1465](https://github.com/lakekeeper/lakekeeper/issues/1465)) ([c9c4b5e](https://github.com/lakekeeper/lakekeeper/commit/c9c4b5eec13d0c92167a372c57088b0cac501f91))


### Bug Fixes

* **ci:** Revert 0.10.3 release ([dfdbdcf](https://github.com/lakekeeper/lakekeeper/commit/dfdbdcf77923f36b1d2ea1a84cd494dad9f4bc9d))
* **ci:** Use gnu instead of musl for ARM images ([#1508](https://github.com/lakekeeper/lakekeeper/issues/1508)) ([621dfa4](https://github.com/lakekeeper/lakekeeper/commit/621dfa40d06473a2a36b1ac62977bda7f6bd61ed))
* Concurrent Table Update Error message & Server side retry ([#1527](https://github.com/lakekeeper/lakekeeper/issues/1527)) ([f283699](https://github.com/lakekeeper/lakekeeper/commit/f28369999097351241a6732754952945d7f8d029))
* CORS allow access delegation & etag headers ([#1455](https://github.com/lakekeeper/lakekeeper/issues/1455)) ([5f8c665](https://github.com/lakekeeper/lakekeeper/commit/5f8c66598cd59061c682b70b3e81c9c888fec1ba))
* Debug assertion table identifier mismatch for signer ([#1460](https://github.com/lakekeeper/lakekeeper/issues/1460)) ([684c690](https://github.com/lakekeeper/lakekeeper/commit/684c690244ce63a609d12a46d98b2e85d5df0ee1))
* Headers should be lowercase ([#1457](https://github.com/lakekeeper/lakekeeper/issues/1457)) ([06ad77e](https://github.com/lakekeeper/lakekeeper/commit/06ad77eb74c6b48520dcd5fafbbd99191d0b67ad))
* **linter:** fix linter errors for implicit cloning ([#1477](https://github.com/lakekeeper/lakekeeper/issues/1477)) ([4865d53](https://github.com/lakekeeper/lakekeeper/commit/4865d53da00e384e6cae587adbdacb37ffee2c8f))
* Make get_role_metadata work accross projects ([#1536](https://github.com/lakekeeper/lakekeeper/issues/1536)) ([ca344a1](https://github.com/lakekeeper/lakekeeper/commit/ca344a19343d782011e220de59b2d40513eb8c41))
* **openfga:** Delete user relations pagination ([#1507](https://github.com/lakekeeper/lakekeeper/issues/1507)) ([cb9908e](https://github.com/lakekeeper/lakekeeper/commit/cb9908e61c5b6cb31af06220a729e73bf9d7a72c))
* **openfga:** use url encode string when `Actor` is `Principal` in `to_openfga` ([#1521](https://github.com/lakekeeper/lakekeeper/issues/1521)) ([ca24218](https://github.com/lakekeeper/lakekeeper/commit/ca2421860aa8b7cd0bf504cafa12b2b9c90744e3))
* Remove explicit schema qualification to allow for dynamic override via: ([#1528](https://github.com/lakekeeper/lakekeeper/issues/1528)) ([69b960d](https://github.com/lakekeeper/lakekeeper/commit/69b960d3615a443c1bfffe98da571a9bbed5e601))
* remove redundant clone() before to_string() ([#1489](https://github.com/lakekeeper/lakekeeper/issues/1489)) ([fe9cf81](https://github.com/lakekeeper/lakekeeper/commit/fe9cf8165cab634d0a5e720f30e207af088744bd))
* Restrict cross-project Role Search, but allow cross-project Role Metadata get ([0b6ea38](https://github.com/lakekeeper/lakekeeper/commit/0b6ea38cc731203d7170b7eced99ffd15d8aa1ef))
* support view creation without "properties" (fix trino security invoker) ([#1545](https://github.com/lakekeeper/lakekeeper/issues/1545)) ([74bfb5c](https://github.com/lakekeeper/lakekeeper/commit/74bfb5ce9cbf974091b9811ccb350f12f24886a8))
* TaskQueueConfigFilter::WarehouseId should not require ProjectId ([#1554](https://github.com/lakekeeper/lakekeeper/issues/1554)) ([f32251c](https://github.com/lakekeeper/lakekeeper/commit/f32251c17e1e2ebfde033fb2d7d63bd71be7715b))
* Trino OPA bridge execute procedures ([#1541](https://github.com/lakekeeper/lakekeeper/issues/1541)) ([5d27125](https://github.com/lakekeeper/lakekeeper/commit/5d27125950e1124f5c55513028b5144bb2ff75b1))
* Use fallbacks instead of Err for vended cred. / remote-signing ([2eaedf6](https://github.com/lakekeeper/lakekeeper/commit/2eaedf6e68b47f2f48591635ecabe4470eadd671))
* Use read-pool for checks when flushing statistics ([d9ddda8](https://github.com/lakekeeper/lakekeeper/commit/d9ddda899d50bf19d97af66ef91d9c927d7ed087))
* Use read-pool for checks when flushing statistics ([#1526](https://github.com/lakekeeper/lakekeeper/issues/1526)) ([989bc8d](https://github.com/lakekeeper/lakekeeper/commit/989bc8d9589b939f087dfcf93dbf4fb1da0c566a))


### Documentation

* Add reference to Starburst query engine ([#1523](https://github.com/lakekeeper/lakekeeper/issues/1523)) ([32a17ea](https://github.com/lakekeeper/lakekeeper/commit/32a17ea73c9e2dde870763cf71ec48bdb63fd8d4))
* add RisingWave as a REST-compatible client ([#1496](https://github.com/lakekeeper/lakekeeper/issues/1496)) ([bd09d47](https://github.com/lakekeeper/lakekeeper/commit/bd09d4779ec6fb1046a88d8ed79d04799117ef05))


### Miscellaneous Chores

* Bump MSRV to 1.88 ([77bb206](https://github.com/lakekeeper/lakekeeper/commit/77bb20691001f3cb3f383b0e928d517be1943d49))
* Components UI ([2b188d5](https://github.com/lakekeeper/lakekeeper/commit/2b188d50194426f3e59fe23c8bcecad86a804c0d))
* **deps:** Iceberg 0.8, openfga 0.5, tonic 0.14, middle 0.4, limes 0.3 ([#1553](https://github.com/lakekeeper/lakekeeper/issues/1553)) ([a7abc10](https://github.com/lakekeeper/lakekeeper/commit/a7abc1039c91875c0f7ae3c01f8254053d471e8c))
* **deps:** update all non-major dependencies ([#1445](https://github.com/lakekeeper/lakekeeper/issues/1445)) ([4bf070c](https://github.com/lakekeeper/lakekeeper/commit/4bf070c0179bf79a738c1cfa5c64053c9dcb273f))
* **docs:** Cedar Authorizer ([#1512](https://github.com/lakekeeper/lakekeeper/issues/1512)) ([375ebdf](https://github.com/lakekeeper/lakekeeper/commit/375ebdf01f3a7fe26e33cb868ac67b2f9f441e2e))
* **docs:** Document Credential Vending ([#1531](https://github.com/lakekeeper/lakekeeper/issues/1531)) ([d3c41cf](https://github.com/lakekeeper/lakekeeper/commit/d3c41cf04e072d276b1bce8da1a9d54ab4f8df0d))
* **docs:** Update directory paths in getting-started.md ([#1548](https://github.com/lakekeeper/lakekeeper/issues/1548)) ([d97b32a](https://github.com/lakekeeper/lakekeeper/commit/d97b32abafb28c3beaa5acab07ad4af335ab347d))
* Improve Azure SAS generation logs ([#1522](https://github.com/lakekeeper/lakekeeper/issues/1522)) ([737d1ff](https://github.com/lakekeeper/lakekeeper/commit/737d1ffdd911a0ea543832a3fd3dd06ecf94e3c0))
* Improve IO Errors ([#1487](https://github.com/lakekeeper/lakekeeper/issues/1487)) ([510c551](https://github.com/lakekeeper/lakekeeper/commit/510c551e89fe81b25c7c3ea59a77a7c3785ab899))
* Introduce open-api feature to gate utoipa and swagger ([#1458](https://github.com/lakekeeper/lakekeeper/issues/1458)) ([c39d96e](https://github.com/lakekeeper/lakekeeper/commit/c39d96e9c39ed86f8c4357afe525c2794e2748ae))
* **main:** release 0.10.3 ([#1446](https://github.com/lakekeeper/lakekeeper/issues/1446)) ([b8fcf54](https://github.com/lakekeeper/lakekeeper/commit/b8fcf54c627d48a547ef0baf6863949b68579388))
* **permissions:** Restrict Endpoint Statistics access to Warehouse Assignee and above ([0b6ea38](https://github.com/lakekeeper/lakekeeper/commit/0b6ea38cc731203d7170b7eced99ffd15d8aa1ef))
* Remove "name" filter in `ListRolesQuery`. Use more efficient search instead ([ca9153b](https://github.com/lakekeeper/lakekeeper/commit/ca9153b3a98ecf2d80dcd87ab19a6bdf96de48a4))
* Remove `Can` prefix from rust Action types ([53a0e4a](https://github.com/lakekeeper/lakekeeper/commit/53a0e4a6ee572ef8bf47cdc4be8067efede9a15c))
* remove build-with-alpine ([#1514](https://github.com/lakekeeper/lakekeeper/issues/1514)) ([5d3436e](https://github.com/lakekeeper/lakekeeper/commit/5d3436e87c1756c7a94a89987ef2c6d13520c479))
* remove dependcy on forked rdkafka and remove unneccessaty build-dependency on openssl-sys ([#1515](https://github.com/lakekeeper/lakekeeper/issues/1515)) ([c53be9b](https://github.com/lakekeeper/lakekeeper/commit/c53be9b7184d479b2578e5718fc2357dd51634cb))
* remove deprecated undrop_tabular and project_by_id endpoints ([25d777b](https://github.com/lakekeeper/lakekeeper/commit/25d777b74861046da04b186141db5ba762000738))
* Rename `SecretIdent` to `SecretId` for consistency ([443548a](https://github.com/lakekeeper/lakekeeper/commit/443548a518165c6d175a5f929531e4fe49e9ed5b))
* **tests:** Add trino information_schema.tables test ([#1456](https://github.com/lakekeeper/lakekeeper/issues/1456)) ([665d8c9](https://github.com/lakekeeper/lakekeeper/commit/665d8c9e3b75c7140374b95e47b1d35e684c9b84))
* Update examples to use new /actions endpoints ([#1510](https://github.com/lakekeeper/lakekeeper/issues/1510)) ([3408454](https://github.com/lakekeeper/lakekeeper/commit/3408454b6323bca64710c8db2ab85d9bf0b47435))
* Update Plus API, UI v0.11 ([#1555](https://github.com/lakekeeper/lakekeeper/issues/1555)) ([790462b](https://github.com/lakekeeper/lakekeeper/commit/790462b802f30d320253801ec18a4e0092f28f1e))
* Update README.md ([cebc453](https://github.com/lakekeeper/lakekeeper/commit/cebc453b2fd5431a71d24dca95d4cfb5769d6728))
* Update to edition 2024 ([#1505](https://github.com/lakekeeper/lakekeeper/issues/1505)) ([203959a](https://github.com/lakekeeper/lakekeeper/commit/203959a46242ab38def9655a801ae9b09e6e3512))
* use rustls for gcloud storage ([#1506](https://github.com/lakekeeper/lakekeeper/issues/1506)) ([4233ca5](https://github.com/lakekeeper/lakekeeper/commit/4233ca5838842e5fbfe4deff353f73a9670746b4))
* Use structured error logs (requires tracing_unstable) ([#1504](https://github.com/lakekeeper/lakekeeper/issues/1504)) ([5c905df](https://github.com/lakekeeper/lakekeeper/commit/5c905df3d9679d9f990924064c7c7bee8f17f286))

## [0.10.3](https://github.com/lakekeeper/lakekeeper/compare/v0.10.2...v0.10.3) (2025-10-15)


### Features

* Add `debug_migrate_before_serve` env var ([#1426](https://github.com/lakekeeper/lakekeeper/issues/1426)) ([8022192](https://github.com/lakekeeper/lakekeeper/commit/8022192f1e0a8a9b71b8bbfaac340f19381cea3e))
* **examples:** add k8s iceberg sink connector (avro) ([#1336](https://github.com/lakekeeper/lakekeeper/issues/1336)) ([41ec6aa](https://github.com/lakekeeper/lakekeeper/commit/41ec6aab525e22edb1607e9f7899fc81b35c7f59))
* Expose License Information via API ([#1432](https://github.com/lakekeeper/lakekeeper/issues/1432)) ([612b2f9](https://github.com/lakekeeper/lakekeeper/commit/612b2f97f0f24e6afa6a501d7a1ab1589fb0a674))
* Move OpenFGA Authorizer to separate crate ([#1421](https://github.com/lakekeeper/lakekeeper/issues/1421)) ([7a9f235](https://github.com/lakekeeper/lakekeeper/commit/7a9f235158520ca25edd8bba26d340e99c521a2e))
* Validate Downscoping works on Warehouse creation ([#1437](https://github.com/lakekeeper/lakekeeper/issues/1437)) ([6e1d3f9](https://github.com/lakekeeper/lakekeeper/commit/6e1d3f97a2bbd14b93b6fea0f31875465c211719))


### Bug Fixes

* Better normalization for ARNs in S3 Profile ([#1441](https://github.com/lakekeeper/lakekeeper/issues/1441)) ([556b760](https://github.com/lakekeeper/lakekeeper/commit/556b7604399de3c7a656025fd5905d187a00214c))
* **ci:** Revert 0.10.3 release ([dfdbdcf](https://github.com/lakekeeper/lakekeeper/commit/dfdbdcf77923f36b1d2ea1a84cd494dad9f4bc9d))
* **deps:** update all non-major dependencies ([#1429](https://github.com/lakekeeper/lakekeeper/issues/1429)) ([e1865ab](https://github.com/lakekeeper/lakekeeper/commit/e1865abf65d6cfb1542bc2024faa9f694a00659e))


### Documentation

* Add info about installing sqlx to developer-guide.md ([#1438](https://github.com/lakekeeper/lakekeeper/issues/1438)) ([2b2f14d](https://github.com/lakekeeper/lakekeeper/commit/2b2f14d3cad3537f046675bb956f905eddd089fd))
* Update developer-guide.md ([#1439](https://github.com/lakekeeper/lakekeeper/issues/1439)) ([cfd6f56](https://github.com/lakekeeper/lakekeeper/commit/cfd6f56ee2e3d06e741d492cf3a74a1a3666e627))


### Miscellaneous Chores

* **ci:** Fix release please ([#1433](https://github.com/lakekeeper/lakekeeper/issues/1433)) ([7605a91](https://github.com/lakekeeper/lakekeeper/commit/7605a91d13ab75d485e2e4f9b84b26d257530609))
* **deps:** update all non-major dependencies ([#1436](https://github.com/lakekeeper/lakekeeper/issues/1436)) ([be514cf](https://github.com/lakekeeper/lakekeeper/commit/be514cf70791152d487e4486ce5f2c828d33124a))
* **deps:** update all non-major dependencies ([#1442](https://github.com/lakekeeper/lakekeeper/issues/1442)) ([af4a629](https://github.com/lakekeeper/lakekeeper/commit/af4a62980647a8a89be0b167babf5abb64c9a00e))
* **main:** release 0.10.3 ([#1427](https://github.com/lakekeeper/lakekeeper/issues/1427)) ([8722399](https://github.com/lakekeeper/lakekeeper/commit/8722399a0ffa4be9874e0f347a15557ad44b8443))
* Rename src/service -&gt; src/server, trait Catalog -&gt; CatalogStore ([#1428](https://github.com/lakekeeper/lakekeeper/issues/1428)) ([602191b](https://github.com/lakekeeper/lakekeeper/commit/602191b70507413df4415bcb1fce8f49195e5c5d))
* **renovate:** Group dependencies ([0475096](https://github.com/lakekeeper/lakekeeper/commit/047509686d2d71883f381f436ac54d8761770bbe))
* **renovate:** ignore additional deps ([c9a6149](https://github.com/lakekeeper/lakekeeper/commit/c9a61497325591aeff470b38da82ec4e60139aee))
* Restructure catalog_store into multiple modules ([#1434](https://github.com/lakekeeper/lakekeeper/issues/1434)) ([dde8c75](https://github.com/lakekeeper/lakekeeper/commit/dde8c7566183e088e97d7997c11408952dce8154))

## Changelog
