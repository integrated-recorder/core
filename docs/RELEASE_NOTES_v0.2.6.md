# Integrated Recorder 0.2.6

## 원본 스트림 보관

- **새 녹화**에서 직접 입력 형식을 선택할 수 있습니다. 기존 HLS 입력과 예약은 그대로 유지됩니다. 연속 MPEG-TS는 원본을 보존하며, 지원하는 코덱과 시간 정보가 있으면 브라우저에서 재생하고 탐색할 수 있습니다.
- 알 수 없는 컨테이너도 연속 바이트로 보관할 수 있습니다. 패킷 입력은 길이와 경계를 보존합니다. 영상과 음성이 나뉘어 있으면 플러그인이 최대 8개 트랙을 따로 제공할 수 있습니다.
- 녹화를 마친 뒤 내보내기 권한이 있는 사용자는 원본을 다운로드할 수 있습니다. 여러 트랙은 압축하지 않은 ZIP으로 내려받습니다. 바이트·패킷 보관본에는 재생 시간이나 플레이어를 임의로 표시하지 않습니다.
- 암호화된 복제본을 복원할 때 트랙, 바이트 위치와 무결성을 검증합니다. 마지막 원본이 충돌 상태이면 앞부분만 완전한 파일로 제공하지 않습니다.

[플러그인 SDK v0.5.0](https://github.com/integrated-recorder/adapter-sdk-go/releases/tag/v0.5.0)에서 `media_stream`을 지원합니다. 플랫폼별 로그인, 재생 주소 해석과 WebRTC 연결은 해당 플러그인이 담당합니다. 이 릴리스에는 SOOP Grid 또는 YouTube 전용 플러그인이 포함되지 않습니다. [입력 형식과 제한 사항](https://github.com/integrated-recorder/core/blob/v0.2.6/docs/MEDIA_ARCHIVE.md)

## 기존 설치 업데이트

**새 직접 입력 형식을 사용하려면 Docker 이미지까지 업데이트하세요.** 기존 Host의 서명된 웹 업데이트는 Control Plane과 Recorder Engine을 교체하고 기존 플러그인 묶음을 유지합니다. 새 입력 형식은 v0.2.6 이미지의 번들 소스를 적용한 뒤 나타납니다.

설치 디렉터리, 상태 볼륨 및 녹화 저장소를 백업하고 진행 중인 녹화와 쓰기 작업을 마치세요. 기존 설치기의 `deployment.json`이 있는 디렉터리를 `IR_INSTALL_DIR`로 지정하고, 공식 v0.2.6 소스에서 실행하세요.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.6
```

기동 후 **시스템 → 업데이트**에서 Host와 앱 버전을 확인하고 **새 녹화**에서 입력 형식을 확인하세요. 새 형식으로 녹화 중에는 엔진을 전환하지 마세요. 세그먼트만 읽는 구버전은 새 형식 녹화를 열 수 없습니다. 해당 데이터를 삭제하거나 초기화하지 말고 호환 버전에서 다시 여세요.

## English

Core now archives continuous bytes, length-prefixed packets and timed MPEG-TS alongside HLS. Plugins can produce separate tracks with the Go SDK v0.5.0. Original downloads verify each unit. Byte and packet captures are archive-only. Platform-specific access and signaling require the corresponding adapter.

Back up the existing installation, state and recordings. Finish active writes before upgrading. A signed web update replaces the application while retaining the Host and its pinned adapters. Use the official installer command above to update the Docker image and enable the new bundled direct input formats. Older readers cannot open native streams. Preserve the archive and reopen it with a compatible version.
