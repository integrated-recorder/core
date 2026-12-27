# Integrated Recorder 0.2.2

## 녹화와 라이브러리

- 대시보드, 새 녹화, 자동 녹화에서 지원하는 채널 주소로 활성 소스를 찾습니다. 방송 정보를 미리 보고 제목을 비워 두거나 직접 정할 수 있습니다. 직접 쓴 제목은 보존합니다.
- 채널과 방송의 고유 ID로 녹화본을 묶고 채널별 녹화 수와 용량을 표시합니다. 식별할 수 없는 이전 녹화는 미분류로 남습니다.
- 세그먼트 진행률은 실제 수신량을 사용합니다. 전체 크기를 모를 때는 수신 활동을, 빠르게 끝난 작업은 마지막 위치를 잠깐 표시합니다.
- 모바일 화면의 표와 긴 파일명, 키보드 탐색, 녹화 중 처음 재생할 때의 대기 동작을 개선했습니다. 대시보드 집계와 녹화 목록 조회에 필요한 메모리도 줄였습니다.
- 플러그인 업데이트 상태, 계정 전환 시 화면에 남는 정보, 자동 녹화 규칙 저장과 재시작 처리를 수정했습니다.

## 치지직

[CHZZK v0.1.2](https://github.com/integrated-recorder/source.chzzk/releases/tag/v0.1.2)는 별도 설치합니다. **플러그인 → Registry 새로고침 → CHZZK**에서 설치하거나 업데이트하세요. 공개 목록은 최대 20개 채널을 익명으로 조회합니다. 연령 제한 방송에는 시청 권한이 있는 본인 계정의 기존 세션 설정이 필요합니다. 세션 저장과 시청 권한 확인은 구분됩니다.

## 설치와 업데이트

기존 설치 설정과 상태, 녹화 저장소를 백업하고 실행 중인 녹화와 업데이트가 끝났는지 확인하세요. 이전 이미지와 배포 기록을 보관하세요. Runtime Host까지 갱신하려면 공식 v0.2.2 소스에서 기존 설치 디렉터리를 지정합니다.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.2
```

서명된 번들을 사용하는 웹 업데이트는 Control Plane과 Engine을 갱신합니다. 실행 중인 Host와 컨테이너 이미지는 그대로 유지합니다. 새 세대가 활성화됐거나 상태가 불명확한 실패에서는 이전 이미지를 강제로 실행하지 마세요. 보류 기록을 보존하고 원인을 해결한 뒤 같은 설치 명령을 재시도하세요.

## Known limits

- The new CHZZK browser and channel features require the separate plugin. An official viewer OAuth flow for restricted HLS playback has not been verified. Existing session settings remain supported.
- In Linux WebKit, a paused remote player recovered its position after a transient media error. Physical iPhone Safari and external NAT conditions remain unverified.
- An earlier development test exceeded the 15-second window for a second segment after handover. Subsequent instrumented runs completed within the limit. The cause of that isolated delay remains unknown.
- The signed web update leaves the Host and storage provider in place. Use the image installer when upgrading those components. Keep backups and the previous release until restart, recording and VOD checks succeed.
