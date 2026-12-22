# Discovery와 Witness 독립 호스트 설치

Linux systemd 호스트 5대에 Discovery 2개와 Witness 3개를 각각 설치한다. 아래는 Debian 계열 명령이다. 운영자와 장애 영역도 분리한다. 같은 호스트에 여러 인스턴스를 띄우면 독립성 수용 시험을 충족하지 않는다. HTTPS 인증서는 각 호스트의 DNS 이름에 유효해야 하며 Recorder와 시험 노드가 인증서 체인을 신뢰해야 한다. 서비스는 기본적으로 loopback에만 바인딩한다. 이 문서는 방화벽이나 공개 DNS를 변경하지 않는다. 수용 시험용 사설망에서 필요한 Recorder 주소에만 접근을 허용한다.

## 각 호스트에서 빌드

Go 1.26 이상, Git, sudo, curl이 필요하다. 승인된 개발 커밋의 **전체 SHA**를 입력한다. 모든 호스트와 Recorder에 같은 SHA를 사용한다. 저장소 접근 권한이 있는 계정으로 실행한다.

```sh
printf '승인된 전체 개발 SHA: '; read -r SHA
test "${#SHA}" -eq 40 || { echo '전체 SHA 필요'; exit 1; }
git clone https://github.com/integrated-recorder/core.git ir-core
cd ir-core
git fetch origin "$SHA"
git checkout --detach "$SHA"
test "$(git rev-parse HEAD)" = "$SHA" || exit 1
go version
BUILD=$(mktemp -d)
sudo install -d -m 0755 /usr/local/libexec
go build -trimpath -o "$BUILD"/ir-discovery-directory ./cmd/discovery-directory
go build -trimpath -o "$BUILD"/ir-identity-witness ./cmd/identity-witness
```

## Discovery 호스트 각각

해당 호스트의 인증서 체인과 TLS 개인키를 안전한 경로에 미리 준비한다. 아래 경로를 실제 파일로 지정한다. 인증서에는 중간 인증서가 포함되어야 한다. `BIND`에는 해당 호스트의 사설 IPv4 주소를 입력한다.

```sh
printf '사설 IPv4: '; read -r BIND
printf '인증서 체인 절대 경로: '; read -r CERT
printf 'TLS 개인키 절대 경로: '; read -r KEY
sudo useradd --system --no-create-home --user-group --shell /usr/sbin/nologin ir-discovery
sudo install -d -o root -g ir-discovery -m 0750 /etc/ir-discovery
sudo install -o root -g root -m 0755 "$BUILD"/ir-discovery-directory /usr/local/libexec/ir-discovery-directory
sudo install -o root -g ir-discovery -m 0644 "$CERT" /etc/ir-discovery/fullchain.pem
sudo install -o ir-discovery -g ir-discovery -m 0600 "$KEY" /etc/ir-discovery/tls-key.pem
sed "s/127.0.0.1:8443/${BIND}:8443/" deploy/v02/discovery.env.example | sudo tee /etc/ir-discovery/service.env >/dev/null
sudo install -m 0644 deploy/v02/ir-discovery.service /etc/systemd/system/ir-discovery.service
sudo systemctl daemon-reload
sudo systemctl enable --now ir-discovery
sudo systemctl status ir-discovery --no-pager
```

systemd가 `/var/lib/ir-discovery`를 0700으로 생성한다. 각 호스트의 저장소는 별도로 유지한다. 재시작과 배포 시 삭제하지 않는다.

## Witness 호스트 각각

각 운영자가 자신의 호스트에서 독립 서명키를 한 번 생성한다. 기존 키가 있으면 생성 명령을 건너뛴다. TLS 키와 Witness 서명키는 별개다.

```sh
printf '사설 IPv4: '; read -r BIND
printf '인증서 체인 절대 경로: '; read -r CERT
printf 'TLS 개인키 절대 경로: '; read -r KEY
sudo useradd --system --no-create-home --user-group --shell /usr/sbin/nologin ir-witness
sudo install -d -o root -g ir-witness -m 0750 /etc/ir-witness
sudo install -d -o ir-witness -g ir-witness -m 0700 /var/lib/ir-witness /var/lib/ir-witness/data
sudo install -o root -g root -m 0755 "$BUILD"/ir-identity-witness /usr/local/libexec/ir-identity-witness
sudo install -o root -g ir-witness -m 0644 "$CERT" /etc/ir-witness/fullchain.pem
sudo install -o ir-witness -g ir-witness -m 0600 "$KEY" /etc/ir-witness/tls-key.pem
sudo -u ir-witness /usr/local/libexec/ir-identity-witness --generate-key --signing-key /var/lib/ir-witness/signing-key.pem
sed "s/127.0.0.1:9443/${BIND}:9443/" deploy/v02/witness.env.example | sudo tee /etc/ir-witness/service.env >/dev/null
sudo install -m 0644 deploy/v02/ir-witness.service /etc/systemd/system/ir-witness.service
sudo systemctl daemon-reload
sudo systemctl enable --now ir-witness
sudo systemctl status ir-witness --no-pager
```

키 생성 출력의 `public_key`, `key_id`를 운영자가 별도 인증된 경로로 Recorder 운영자에게 전달한다. 개인키는 전달하지 않는다. 서명키와 data 디렉터리는 안전하게 백업한다. 복구 시 [Witness 명세](PROTOCOL_WITNESS_V1.ko.md)의 독립 정족수 대조 절차를 따른다. 과거 스냅샷을 그대로 재가입시키지 않는다.

## 연결 확인

각 서비스의 실제 DNS 이름으로 Recorder 네트워크에서 실행한다. 사설 CA라면 승인된 CA를 시스템 신뢰 저장소에 설치하거나 curl에 `--cacert /path/to/ca.pem`을 지정한다. 인증서 검증을 끄지 않는다.

```sh
curl --fail --show-error https://discovery1.example.test:8443/healthz
curl --fail --show-error https://discovery2.example.test:8443/healthz
curl --fail --show-error https://witness1.example.test:9443/healthz
curl --fail --show-error https://witness2.example.test:9443/healthz
curl --fail --show-error https://witness3.example.test:9443/healthz
```

Discovery는 `ok`, Witness는 `ready`를 반환한다. 실패하면 해당 호스트에서 `sudo journalctl -u ir-discovery -n 50 --no-pager` 또는 `sudo journalctl -u ir-witness -n 50 --no-pager`로 확인한다. TLS 파일은 symlink 대신 일반 파일을 사용한다. 인증서 갱신 후 키 권한을 유지하고 서비스를 재시작한다. 상태 확인만으로 이력 게시나 원격 인가 성공을 증명할 수 없다.

## Recorder 설치 설정 전달

운영자가 확인한 실제 URL과 각 Witness의 base64url 공개키로 다음 JSON을 작성한다. 예시 문자열을 모두 교체한다. 키는 패딩 없는 32바이트 Ed25519 공개키 인코딩이다. URL은 서로 다른 HTTPS 호스트를 사용한다.

```json
{
  "discovery": [
    "https://discovery1.example.test:8443",
    "https://discovery2.example.test:8443"
  ],
  "threshold": 2,
  "witnesses": [
    {"url": "https://witness1.example.test:9443", "public_key": "REPLACE_WITH_WITNESS_1_PUBLIC_KEY"},
    {"url": "https://witness2.example.test:9443", "public_key": "REPLACE_WITH_WITNESS_2_PUBLIC_KEY"},
    {"url": "https://witness3.example.test:9443", "public_key": "REPLACE_WITH_WITNESS_3_PUBLIC_KEY"}
  ]
}
```

파일을 `identity-network.json`으로 저장하고 Recorder 설치 명령에 `--identity-network-config /absolute/path/identity-network.json`을 추가한다. 설치기는 공개 설정을 deployment metadata에 고정하고 Runtime Host에 전달한다. Recorder 컨테이너에서도 HTTPS CA와 DNS가 신뢰·해석되어야 한다. 기존 설치 변경은 설치기의 정상 업데이트 절차로 적용한다.

신규 신원은 genesis를 먼저 게시한다. 기존 RC12 신원은 [Witness 명세](PROTOCOL_WITNESS_V1.ko.md)의 서명된 전환 문서를 동일하게 각 운영자에게 전달하고 로컬 승인한다. OwnerSubject는 controller 신원 승인 후 처리한다. 이후 실제 서로 다른 Recorder에서 위임, 폐기, 재시작, Witness 한 곳 장애와 정족수 미달 시 거부를 확인한다. 정상 health 응답이나 서로 다른 URL만으로 분산 acceptance를 완료 처리하지 않는다.
