# 외부 TURN 수용 시험

독립 Linux TURN 호스트와 서로 다른 네트워크의 Recorder 두 대를 사용한다. Discovery/Witness 구성과 신원 위임은 별도로 완료해야 한다. 아래 예는 공인 IPv4가 인터페이스에 직접 할당된 전용 Debian/Ubuntu 호스트의 UDP 시험이다. 예시 주소를 실제 주소로 바꾼다. TLS/TCP가 필요한 환경은 인증서와 별도 포트 정책을 추가하고 별도로 검증한다.

## TURN 호스트

배포 권한이 있는 호스트에서 패키지를 준비한다. 기존 coturn 서비스가 있다면 별도 호스트를 사용한다. 배포판 패키지 설치 시 기본 서비스가 시작될 수 있으므로 외부 방화벽은 준비가 끝날 때까지 닫아 둔다.

```sh
sudo apt-get update
sudo apt-get install coturn
sudo systemctl disable --now coturn
```

DNS A 레코드 `turn.example.org`를 공인 주소로 연결한다. 아래 스크립트는 비밀을 화면에 출력하지 않고 생성한다. 기존 파일이 있으면 중단한다. `PUBLIC_IP`는 실제 인터페이스 IPv4로 수정한다.

```sh
sudo env PUBLIC_IP=203.0.113.10 TURN_NAME=turn.example.org python3 deploy/v02/configure-turn.py
sudo systemd-run --unit=ir-turn --property=User=turnserver \
  --property=RuntimeDirectory=ir-turn --property=StandardOutput=null \
  --property=StandardError=null /usr/bin/turnserver -c /etc/ir-turn/turnserver.conf
sudo systemctl is-active ir-turn
sudo ss -lun 'sport = :3478'
```

이 임시 systemd unit은 재부팅 시 자동 복구되지 않는다. 배포판에서 서비스 계정 이름이 다르면 실제 전용 계정과 그룹으로 바꾼다. 로그 출력을 버려 사용자명 등의 노출을 줄인다. 실패 시 서비스 계정의 설정 파일 읽기 권한과 포트 충돌을 확인한다. 설정 파일 자체에는 비밀이 있으므로 출력하지 않는다.

클라우드 방화벽과 호스트 방화벽에서 UDP 3478 및 UDP 49160–49259를 허용한다. 가능하면 시험 노드의 공인 IP로 제한한다. 응답 트래픽도 허용한다. NAT 뒤 서버라면 포트 보존 전달과 coturn `external-ip=PUBLIC/PRIVATE` 및 private `listening-ip`/`relay-ip` 설정이 필요하다. 해당 구성은 별도 외부 검증한다. 예제는 기본 loopback 차단과 일부 사설 IPv4 차단을 사용한다. 운영망에서는 내부망과 메타데이터 등 접근 불가 대상의 추가 차단 정책도 적용하고, TURN 할당·대역폭과 비용을 감시한다.

## 비밀 전달과 Recorder 설치

`/etc/ir-turn/shared-secret`을 승인된 비밀 관리 채널로 각 Recorder에 전달한다. 채팅, 명령 인수, 셸 기록, URL, 로그에 값을 넣지 않는다. 노드별 파일은 절대 경로의 일반 파일이어야 하며 심볼릭 링크는 허용하지 않는다. Linux Docker에서는 컨테이너 UID 10001이 읽을 수 있도록 파일 소유자를 10001로, 권한을 0400으로 설정한다. 상위 디렉터리의 접근 권한과 Docker daemon의 bind 접근도 확인한다. 예를 들어 비밀 관리 도구가 로컬 private 임시 파일에 값을 기록했다면 다음처럼 설치한다.

```sh
sudo install -o 10001 -g 10001 -m 0400 /private/staging/turn-secret /etc/ir-peer-turn-secret
```

임시 파일은 비밀 관리 절차에 따라 제거한다. 아래는 [개발 설치](INSTALL.ko.md)를 마친 각 노드에서 같은 배포 디렉터리에 중계 전용 설정을 적용하는 예다. TURN 서버도 같은 개발 커밋으로 체크아웃한 저장소 루트에서 설정한다.

```sh
./scripts/install.sh --install-dir "$HOME/ir-v02" \
  --peer-turn-urls 'turn:turn.example.org:3478?transport=udp' \
  --peer-turn-secret-file /etc/ir-peer-turn-secret \
  --peer-turn-credential-ttl 5m --peer-ice-relay-only
```

비밀 파일은 설치기가 읽어 출력하지 않는다. 컨테이너에 읽기 전용으로 마운트하며 Control Plane이 handshake마다 `expiry:NodeID`와 HMAC-SHA1 기반 임시 암호를 생성한다. 기본 TTL은 5분이며 1–10분 범위다. 파일 경로만 배포 metadata에 저장된다. 파일 권한 검사가 실패하면 권한을 넓히지 말고 UID와 Docker bind 접근을 점검한다. 동일 비밀을 공유하는 노드는 모두 발급 권한을 가지므로 신뢰된 노드만 등록한다.

## 경로 검증

1. 두 노드가 신원 이력과 Discovery/Witness 설정을 동기화했는지 확인한다. 위임 노드 또는 유효한 교차 신원 권한으로 연결한다.
2. 양쪽 **설정 → Global Identity → 연결된 Recorder 노드**에서 인증된 세션과 **TURN 중계** 표시를 확인한다. 관리자 API `/api/peer-sessions`도 같은 세션 경로를 제공한다. 미확인 표시는 성공으로 기록하지 않는다.
3. 허가된 원격 스냅샷을 읽고 실제 암호문 전송 및 재생을 확인한다. 양단 경로, 시각, 빌드 commit, 네트워크 분리 근거와 TURN 호스트의 릴레이 포트 트래픽 증가를 기록한다. 비밀·자격 증명·전체 패킷은 증거에 저장하지 않는다.
   TURN 호스트에서 시험 전후 인터페이스 카운터를 비교하고 전송 중 릴레이 소켓을 확인할 수 있다. 패킷 내용은 저장하지 않는다.

   ```sh
   sudo ss -unap '( sport >= :49160 and sport <= :49259 )'
   ip -s link
   ```

   인터페이스 카운터에는 다른 트래픽도 포함된다. 전용 호스트에서 시험 전후 차이를 기록하고 제품 양단의 중계 표시와 실제 데이터 전송 증거를 함께 사용한다. 로컬 릴레이 간 트래픽은 loopback을 지날 수 있으므로 필요하면 해당 인터페이스 카운터도 확인한다.
4. 직접 연결 시험은 양쪽 installer에 `--no-peer-ice-relay-only`를 지정해 다시 실행하고 새 세션의 **직접 연결** 표시를 확인한다. 직접 경로가 선택되지 않으면 직접 연결 성공으로 판정하지 않는다. 직접 경로 실패 후 자동 TURN 대체를 시험할 때는 relay-only를 끈 상태에서 격리 시험망의 노드 간 직접 UDP 경로만 차단하고 TURN 접근은 유지한다. 양단 중계와 데이터 전송을 다시 확인한다. 강제 중계 결과만으로 자동 대체를 판정하지 않는다.

장기 세션의 credential 갱신, ICE restart와 WAN 장애 복구는 별도 시험으로 기록한다. 단일 호스트나 loopback 시험은 외부망 수용 증거가 아니다.

## 복구와 종료

기존 직접 협상을 복원하려면 `--no-peer-ice-relay-only`를 사용한다. TURN/STUN 설정 전체를 제거하려면 installer에 `--disable-peer-ice`를 지정한다. 로컬 녹화 데이터와 application volume은 삭제하지 않는다. 비밀 교체 시 새 비밀 파일 경로를 명시하고 TURN과 양 노드 설정을 조율한다. 기존 세션에 미치는 영향을 고려해 유지보수 시간에 재연결하고 양단 경로를 재검증한다.

시험 종료 후 전용 unit만 중지한다.

```sh
sudo systemctl stop ir-turn
```

외부 방화벽 시험 규칙을 제거한다. 비밀 파일과 설정은 보관 정책에 따라 안전하게 폐기한다. 다른 coturn 서비스나 Recorder 볼륨을 삭제하지 않는다.

설정 참고는 [coturn 공식 설정 예제](https://github.com/coturn/coturn/blob/master/examples/etc/turnserver.conf)를 따른다.
