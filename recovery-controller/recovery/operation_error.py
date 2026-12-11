"""Bounded, public operation diagnostics; never serialize exception bodies or credentials."""
import re
import traceback
from pathlib import Path

STAGES = {
    'RECEIVED': '장애 판단·복구 권한 확인',
    'CLAIMED': '복구 권한 확보·재배치 요청 준비',
    'GENERATION_ADVANCED': '옛 실행 종료 확인',
    'REQUESTED': '옛 실행 종료 확인',
    'OLD_RUN_STOPPED': '새 JobSet 제출 확인',
    'NEW_RUN_SUBMITTED': '새 실행 배치·학습 재개 확인',
    'RESUMING': '학습 재개 확인', 'RESUME': '복원·첫 학습 진행 확인',
    'FINALIZE': '복구 완료 기록',
}
# Describe the failure without copying arbitrary server text, URLs, headers or locals.
HTTP_MESSAGES = {
    400: '요청 형식이 거부되었습니다.', 401: 'API 인증에 실패했습니다.',
    403: 'API 접근 권한이 거부되었습니다.', 404: '요청한 API 리소스를 찾지 못했습니다.',
    409: '다른 변경과 충돌했습니다.', 429: 'API 요청 한도를 초과했습니다.',
}

def capture(exc, stage, now):
    kind = type(exc).__name__
    if not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]{0,79}', kind):
        kind = 'Exception'
    result = dict(schemaVersion=1, recordedAt=int(now), stage=stage,
                  stageLabel=STAGES.get(stage, '복구 처리'), exceptionType=kind,
                  message='복구 처리 중 예외가 발생했습니다. 코드 위치와 서버 로그를 확인하세요.')
    response = getattr(exc, 'response', None)
    status = getattr(exc, 'code', None)
    if isinstance(response, dict):
        metadata = response.get('ResponseMetadata')
        if isinstance(metadata, dict):
            status = metadata.get('HTTPStatusCode', status)
        error = response.get('Error')
        code = error.get('Code') if isinstance(error, dict) else None
        if isinstance(code, str) and re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,79}', code):
            result['serviceErrorCode'] = code
    if type(status) is int and 100 <= status <= 599:
        result['httpStatus'] = status
        result['message'] = HTTP_MESSAGES.get(status,
            '서버가 오류 응답을 반환했습니다.' if status >= 500 else 'API 호출이 실패했습니다.')
    elif isinstance(exc, TimeoutError) or kind in ('ReadTimeoutError', 'ConnectTimeoutError'):
        result['message'] = 'API 응답 또는 연결 대기 시간이 초과되었습니다.'
    elif isinstance(exc, ConnectionError) or kind == 'EndpointConnectionError':
        result['message'] = '외부 서비스에 연결하지 못했습니다.'
    frames = []
    for frame in traceback.extract_tb(exc.__traceback__)[-8:]:
        # No absolute paths, source lines, local variables or exception text.
        frames.append(dict(file=Path(frame.filename).name[:100],
                           function=frame.name[:100], line=frame.lineno))
    if frames:
        result['callPath'] = frames
        result['failureLocation'] = frames[-1]
    return result


def public(value):
    """Only diagnostics produced by capture are projected; reject opaque legacy objects."""
    if not isinstance(value, dict) or value.get('schemaVersion') != 1:
        return None
    result = {}
    for key in ('schemaVersion', 'recordedAt', 'httpStatus'):
        v = value.get(key)
        from recovery.evidence import whole
        if whole(v):
            result[key] = int(v)
    for key in ('stage', 'stageLabel', 'exceptionType', 'message', 'serviceErrorCode'):
        if isinstance(value.get(key), str):
            result[key] = value[key][:500]
    def location(item):
        if not isinstance(item, dict) or not whole(item.get('line')):
            return None
        if not all(isinstance(item.get(k), str) for k in ('file', 'function')):
            return None
        return dict(file=Path(item['file']).name[:100], function=item['function'][:100], line=int(item['line']))
    frames = value.get('callPath')
    if isinstance(frames, list):
        result['callPath'] = [v for f in frames[-8:] if (v := location(f))]
    loc = location(value.get('failureLocation'))
    if loc:
        result['failureLocation'] = loc
    return result
