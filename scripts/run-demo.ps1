# PowerShell 내부 오류가 발생하면 다음 단계로 계속 진행하지 않고 중단한다.
$ErrorActionPreference = 'Stop'
# 콘솔 출력 인코딩을 BOM 없는 UTF-8로 설정해 한글 로그를 읽을 수 있게 한다.
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
# PowerShell이 외부 프로그램으로 넘기는 파이프 입력의 인코딩도 UTF-8로 맞춘다.
$OutputEncoding = [Console]::OutputEncoding

# 어느 폴더에서 실행해도 스크립트 상위의 프로젝트 루트로 이동하고 원래 위치를 기억한다.
Push-Location (Split-Path -Parent $PSScriptRoot)
# 실행 중 오류가 나더라도 finally에서 원래 작업 폴더로 돌아오도록 한다.
try {
    # 브로커와 필요한 초기화 서비스를 백그라운드로 실행하고 브로커가 정상 상태가 될 때까지 기다린다.
    & docker compose -f docker-push-compose.yml up -d --wait push-kafka
    # 외부 프로그램의 실패는 종료 코드로 따로 확인한다. 브로커 준비에 실패하면 테스트를 실행하지 않는다.
    if ($LASTEXITCODE -ne 0) { throw 'Kafka startup failed. Check Docker Desktop.' }
    # 토픽 준비 → 자동 테스트 → 통합 데모 순서로 실행한다. plain은 진행 화면 대신 일반 텍스트 로그를 출력한다.
    & .\gradlew.bat initPushTopics test runDemo --console=plain
    # Gradle 작업 중 실패가 있으면 스크립트도 실패로 종료한다.
    if ($LASTEXITCODE -ne 0) { throw 'Push demo failed. See the output above.' }
} finally {
    # 성공·실패와 관계없이 이 스크립트를 실행하기 전 폴더로 복귀한다.
    Pop-Location
}
