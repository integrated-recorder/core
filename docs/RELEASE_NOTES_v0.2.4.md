# Integrated Recorder 0.2.4

## 업데이트 전 확인

**자동 정리를 사용한다면 먼저 보관 일수와 보호할 녹화를 확인하세요.** 이전 버전에서 정리 대상 조회가 실패하던 설치는 업데이트 후 기존 정책에 따라 오래된 완료 녹화를 다시 삭제할 수 있습니다. 대상이 확실하지 않으면 업데이트 전에 자동 정리를 끄고, 업데이트 후 정리 대상 목록을 확인한 다음 다시 켜세요. 기본값은 계속 꺼짐입니다.

설치 디렉터리, 상태 볼륨, 녹화 저장소를 백업하고 이전 이미지와 마운트를 보존하세요.

## 수정 사항

- 분산 복제를 설정하지 않은 Recorder에서도 복원된 스냅샷 목록을 읽습니다. 복원본이 없으면 빈 목록을 표시하고, 실제 저장소 오류가 있으면 경로와 권한 확인을 안내합니다.
- 자동 녹화 목록과 이력을 열 때 세그먼트 전체를 반복해서 읽던 동작을 줄였습니다. 미리보기를 끈 항목이 다른 미리보기 작업을 밀어내던 문제도 수정했습니다.
- 녹화 시작 응답을 잃으면 기존 요청과 녹화를 대조합니다. 시작 여부가 불확실한 동안 중복 시작을 보류합니다. 경고에 따라 녹화 목록과 저장소, 방송 상태 또는 인증 설정을 확인하세요.
- 좁은 화면에서 자동 녹화 버튼이 잘리거나 확인 시각이 중복되던 문제를 수정했습니다.
- 자동 정리 대상을 여러 페이지로 나누어 읽습니다. 전체 조회가 실패하면 정리를 시작하지 않으며 삭제 직전에 정책과 보호 조건을 다시 확인합니다.
- 웹에서 서명된 앱을 먼저 설치한 뒤 이미지로 업그레이드할 때 이전 버전 검사 때문에 새 Host가 시작되지 않던 문제를 수정했습니다. 설치된 앱의 서명과 파일을 먼저 검증하고, 공식 v0.2.0~v0.2.3은 버전과 커밋이 모두 일치해야 전환합니다.

## 기존 설치 업데이트

공식 서명 키가 등록된 v0.2.3에서는 Recorder의 시스템 업데이트 화면(`/system/updates`)에서 **업데이트 확인 → 다운로드 및 검증 → 활성화** 순으로 진행하세요. 버전과 검증 결과를 먼저 확인하세요. 웹 업데이트로는 Control Plane과 Recorder Engine이 변경되며 Runtime Host와 이미지에 포함된 저장소 실행 파일은 유지됩니다.

Runtime Host와 이미지까지 교체하려면 녹화와 자동 녹화, 다른 쓰기 작업을 멈춘 뒤 v0.2.4 소스에서 아래 명령을 실행하세요. `IR_INSTALL_DIR`은 기존 `deployment.json`이 있는 디렉터리입니다.

```sh
./scripts/install.sh --install-dir "${IR_INSTALL_DIR:?Set the existing installer directory}" --upgrade --version v0.2.4
```

활성 버전, 기존 녹화 재생, 자동 녹화 상태와 정리 대상을 확인하세요. 업데이트가 중단되면 활성 세대와 보류 상태를 확인하고 기존 볼륨과 이미지를 보존하세요. 활성화 이후 이전 이미지를 강제로 시작하지 마세요.

치지직 플러그인은 별도로 관리됩니다. 이 변경은 특정 계정의 시청 권한을 바꾸지 않으며 채널별 인증 문제의 해소를 보장하지 않습니다.

## English

**Review retention before upgrading.** Automatic cleanup can resume deleting older completed recordings under an existing policy once candidate listing works again. If in doubt, turn cleanup off first and review candidates before enabling it again. It remains disabled by default. Back up the installation, state volume and archive.

This patch fixes restored snapshot listing without replication, reduces repeated archive reads for watches and previews, and reconciles uncertain recording starts before retrying. Watch warnings now give more specific guidance, and controls fit smaller screens. Cleanup requires a complete inventory and rechecks eligibility before deletion.

The installer can now move a previously web-updated application to the v0.2.4 image. The Host verifies the installed signature and artifacts first and checks the exact version and commit of each supported stable predecessor from v0.2.0 through v0.2.3.

With a trusted signing key on v0.2.3, use **Check for updates → Download and verify → Activate**. This updates Control Plane and Engine. To replace the Host and bundled storage executable too, stop writers and use the installer command above from v0.2.4 with the existing installation directory. Check playback, watch status and cleanup candidates. Keep pending state and the original volumes if activation is interrupted. CHZZK remains a separate plugin and channel access still depends on the account and platform.
