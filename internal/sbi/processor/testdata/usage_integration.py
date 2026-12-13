"""Run from SMF root. Expose package-private fixture constructors only in a temporary Go overlay."""
import json, subprocess, tempfile
from pathlib import Path

ctx=Path('internal/context').resolve()
proc=Path('internal/sbi/processor').resolve()
with tempfile.TemporaryDirectory() as tmp:
    d=Path(tmp)
    source="""package context
import (
 "testing"
 "context"
 "net"
 "time"
 "github.com/free5gc/openapi/models"
 "github.com/free5gc/smf/internal/idgenerator"
 "github.com/free5gc/smf/internal/pfcp/pfcptype"
 "github.com/free5gc/smf/pkg/factory"
 "github.com/stretchr/testify/require"
)
"""
    for file,fn in [('ha_session_test.go','haSessionFixture'),('ha_usage_test.go','usageFixture')]:
        text=(ctx/file).read_text()
        start=text.index('func '+fn+'(')
        source+=text[start:text.index('\n}',start)+2]+'\n'
    source+="""
func UsageTestSession(t *testing.T,dir string) *SMContext {
 sm:=usageFixture(t,dir)
 seidSMContextMap.Store(uint64(20),sm)
 t.Cleanup(func(){seidSMContextMap.Delete(uint64(20))})
 return sm
}
"""
    (d/'fixture.go').write_text(source)
    (d/'overlay.json').write_text(json.dumps({'Replace':{
        str(ctx/'usage_fixture.go'):str(d/'fixture.go'),
        str(proc/'usage_http_test.go'):str(proc/'testdata/usage_http_test.go')}}))
    subprocess.run(['go','test','-mod=readonly','-overlay',str(d/'overlay.json'),'-count=1',
                    '-timeout=40s','./internal/sbi/processor','-run','^TestCommittedUsageHTTP$','-v'],check=True)
