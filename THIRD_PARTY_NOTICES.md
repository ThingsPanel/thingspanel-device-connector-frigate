# Third-party notices

The independently implemented connector source is MIT. No Frigate or Home Assistant integration source or media is included. Protocol interoperability is described using official documentation. Frigate is a third-party product; this project does not claim endorsement or certification.

- ThingsPanel device-connector-sdk-go v1.1.0: Apache-2.0. The original archive lacked license files; the rights owner's merged grant at commit 01080bb994fe7c1f882da1a1d90f127b42854413 explicitly covers commit fa39f24ea7bdcbe781029ec515713e7804250134 (v1.1.0). See licenses/sdk/LICENSE and licenses/sdk/LICENSE_SCOPE.md.
- Eclipse Paho MQTT Go v1.5.0: upstream dual EPL-2.0 / EDL-1.0 terms and notices in licenses/paho-*.
- gorilla/websocket v1.5.3: BSD-2-Clause; licenses/gorilla-LICENSE.
- golang.org/x/net v0.27.0 and x/sync v0.7.0: BSD-3-Clause, separate PATENTS notices where provided.
- Go standard library: BSD-3-Clause and PATENTS, copied to licenses/go-*.
- The final container uses scratch; no Alpine executables or Frigate runtime are included. The public system CA bundle is included for certificate verification. Build-stage software retains its own license.

Kit service template was used as the development contract reference. The application implementation and reconciliation were independently written for this connector; the SDK remains pinned without replacing old tags or checksums.
