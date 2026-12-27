# Integrated Recorder 0.2.5

## 처음 사용할 때

- 설치기는 선택된 포트로 열 수 있는 주소와 다른 기기에서 SSH 터널로 접속하는 방법을 안내합니다. 관리자 계정을 만들면 저장소를 자동 검사합니다. 쓰기, 읽기, 삭제 등 필수 검사를 통과한 뒤 **설정 완료하고 열기**를 누르세요.
- 첫 화면에서 방송 주소를 붙여넣거나 공개 방송을 찾으세요. 이미 녹화 중이면 진행 상황을 먼저 보여 줍니다. 최근 영상은 같은 탭에서 마지막으로 보던 위치로 돌아갈 수 있습니다.
- 필요한 소스를 설치하거나 인증 설정을 저장한 뒤 같은 채널을 다시 확인할 수 있습니다. 같은 계정과 권한으로 이용하는 탭에서 공개 채널 ID만 잠시 보관합니다. 미검토 플러그인에는 선택하기 전에 방송 조회를 요청하지 않습니다.

## 녹화와 보관함

- 신뢰된 단일 소스의 입력이 충분하면 방송을 확인한 자리에서 **녹화 시작**을 누릅니다. 붙여넣기만으로는 녹화를 시작하지 않습니다. 같은 노드에서 같은 방송을 녹화 중이면 기존 녹화를 열거나 별도 녹화를 선택할 수 있습니다. 방송을 특정할 수 없는 경우에는 채널 일치만 안내합니다.
- 제목은 선택 사항입니다. 시작할 때의 방제, 채널명, 플랫폼과 시각 순으로 정합니다. 직접 지정한 제목과 기존 고정 제목은 유지됩니다. 과거 무제목 녹화는 원본을 바꾸지 않고 화면에서 이름을 보완합니다.
- 오프라인 채널은 방송이 켜질 때마다 자동 녹화하도록 등록할 수 있습니다. 확인 주기와 미리보기는 세부 설정에 있습니다. **새 방송 감시 끄기**를 눌러도 현재 녹화는 계속됩니다. 종료하려면 **현재 녹화 종료**를 사용하세요.
- 보관함에서 최근 녹화와 재생을 먼저 보여 줍니다. 채널과 방송별 탐색, 필터 초기화, 검색 결과 유형과 집계 갱신을 개선했습니다. 녹화 종료와 보관 완료, 봉인, 삭제는 각각 별도 동작입니다.
- 녹화 미디어 크기와 디스크 전체 사용량, 남은 공간을 구분합니다. NFS 설치 후 저장소 설정으로 이동할 수 있습니다. 기존 보관소 인계에는 백업과 쓰기 중단, 동일 보관소 확인 및 명시적 승인이 필요합니다. HTTPS와 앱 업데이트는 각각 별도 화면에서 관리합니다.

## 기존 설치 업데이트

먼저 설치 디렉터리와 상태 볼륨, 보관소를 백업하세요. 자동 정리를 사용한다면 기존 보관 정책과 삭제 대상을 확인하세요. 특히 v0.2.3 이하에서 올릴 때는 [v0.2.4의 정리 정책 안내](https://github.com/integrated-recorder/core/releases/tag/v0.2.4)를 확인하세요.

공식 서명 키를 신뢰하는 v0.2.4에서는 **시스템 → 업데이트 → 업데이트 확인 → 다운로드 및 검증** 순서로 진행하고 대상 버전과 검증 결과를 확인한 뒤 **활성화**를 누르세요. 웹 업데이트는 Control Plane과 Recorder Engine을 교체합니다. Runtime Host와 이미지 내 저장소 실행 파일은 유지됩니다.

Runtime Host까지 교체할 때는 녹화, 감시 및 다른 쓰기 작업을 멈추고 기존 마운트와 이미지를 보존하세요. `IR_INSTALL_DIR`을 기존 `deployment.json`이 있는 디렉터리로 지정한 뒤 v0.2.5 소스에서 실행하세요.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.5
```

업데이트 후 활성 버전과 기존 녹화 재생, 자동 녹화 규칙을 확인하세요. 중단된 경우 활성 세대와 보류 상태를 먼저 확인하세요. 새 세대 활성화 뒤에 구버전 이미지를 강제로 시작하지 마세요. CHZZK 등 외부 플러그인과 플랫폼 계정 권한은 별도로 관리합니다.

## English

Setup now checks storage after the first administrator is created. The dashboard prioritizes starting, monitoring or resuming a recording. A recognized, trusted source with all required inputs can start in one click. Pasting a URL never starts recording. After plugin installation or sign-in, the same tab can reuse a validated public channel ID briefly. Matching active broadcasts on this node offer a link to the existing recording and an explicit separate capture.

A custom title is optional. The default uses the broadcast title at start, channel name, then platform and time. Legacy display names leave existing archives intact. Recurring watches are named separately from recordings. Disabling a watch leaves an active capture running. This release also improves mobile playback, filters, search labels, count refresh, storage reporting and NFS setup. HTTPS and application updates have dedicated settings.

Back up the installation, state and archives. Review retention, especially when upgrading from 0.2.3 or older. On a trusted 0.2.4 installation, check for updates, download, verify and activate under System → Updates. This updates Control Plane and Recorder Engine only. For a full image and Host upgrade, pause all writers and use the installer command above with the original deployment directory. Preserve mounts and the previous image. Verify versions, playback and watches. Never force-start an older image after activation.
