package esl

import (
	"strings"
	"testing"
)

// TestConferenceBuilders 锁定会议命令的线上语法。
//
// 会议子命令极易写错（历史真机结论：`mute/unmute` 不接受布尔参数、
// `norecord` 必须带 `all`、`uuid_hold off` 的 off 在前），因此这里把每个
// builder 的输出逐字钉死——语法漂移会立刻变成测试失败而不是线上静默失效。
func TestConferenceBuilders(t *testing.T) {
	var c Cmd
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"List", c.ConferenceList("3000"), "api conference 3000 list"},
		{"XMLList", c.ConferenceXMLList("3000"), "api conference 3000 xml_list"},
		{"Count", c.ConferenceCount("3000"), "api conference 3000 count"},
		{"BGdial", c.ConferenceBGdial("3000", "loopback/1000"), "api conference 3000 bg_dial loopback/1000"},
		{"Kick", c.ConferenceKick("3000", "3"), "api conference 3000 kick 3"},
		{"Mute", c.ConferenceMute("3000", "3", true), "api conference 3000 mute 3"},
		{"Unmute", c.ConferenceMute("3000", "3", false), "api conference 3000 unmute 3"},
		{"Play", c.ConferencePlay("3000", "/tmp/a.wav"), "api conference 3000 play /tmp/a.wav"},
		{"Moh on", c.ConferenceMoh("3000", true), "api conference 3000 moh on"},
		{"Moh off", c.ConferenceMoh("3000", false), "api conference 3000 moh off"},
		{"Hangup", c.ConferenceHangup("3000", "3"), "api conference 3000 hangup 3"},
		{"Transfer", c.ConferenceTransfer("3000", "3", "1000"), "api conference 3000 transfer 3 1000"},
		// ConferenceOriginate 不是 conference 子命令，而是"呼起一路通话让它入会"
		{"Originate", c.ConferenceOriginate("3000", "user/1000"), "bgapi originate user/1000 &conference(3000)"},
		{"Generic", c.ConferenceCall("3000", "set", "max_members", "50"), "api conference 3000 set max_members 50"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s:\n  得到 %q\n  期望 %q", tc.name, tc.got, tc.want)
		}
		// 会议子命令走 api（同步）；ConferenceOriginate 是起一路通话，走 bgapi（异步）
		if !strings.HasPrefix(tc.got, "api ") && !strings.HasPrefix(tc.got, "bgapi ") {
			t.Errorf("%s: 会议命令必须带 api/bgapi 前缀，得到 %q", tc.name, tc.got)
		}
	}
}

// TestMuteUnmuteTakeNoBoolean 明确记录真机结论：mute/unmute 后面不能带 true/false，
// 多写的参数会被当成 quiet。这里防止有人"顺手"把布尔值拼进去。
func TestMuteUnmuteTakeNoBoolean(t *testing.T) {
	var c Cmd
	for _, mute := range []bool{true, false} {
		got := c.ConferenceMute("3000", "3", mute)
		if strings.Contains(got, "true") || strings.Contains(got, "false") {
			t.Errorf("mute/unmute 不应带布尔参数: %q", got)
		}
	}
}

// TestBasicCommandBuilders 覆盖其余命令构造器（连接层与事件层）。
func TestBasicCommandBuilders(t *testing.T) {
	var c Cmd
	cases := []struct {
		name string
		got  string
		want string
	}{
		{"API", c.API("status"), "api status"},
		{"API 带参", c.API("uuid_getvar", testUUID, "quality_flag"), "api uuid_getvar " + testUUID + " quality_flag"},
		{"BGAPI", c.BGAPI("originate", "user/1000", "&park"), "bgapi originate user/1000 &park"},
		{"Event", c.Event("plain", "CHANNEL_ANSWER", "DTMF"), "event plain CHANNEL_ANSWER DTMF"},
		{"NoEvents", c.NoEvents(), "noevents"},
		{"MyEvents", c.MyEvents(), "myevents"},
		{"Filter", c.Filter("Unique-ID", testUUID), "filter Unique-ID " + testUUID},
		{"FilterDelete", c.FilterDelete("Unique-ID", testUUID), "filter delete Unique-ID " + testUUID},
		{"Divert", c.Divert("10.0.0.9:8021"), "divert 10.0.0.9:8021"},
		{"Log", c.Log("debug"), "log debug"},
		{"NoLog", c.NoLog(), "nolog"},
		{"Linger", c.Linger(), "linger"},
		{"UnLinger", c.UnLinger(), "unlinger"},
		{"Exit", c.Exit(), "exit"},
		{"Connect", c.Connect("Socket-Mode", "async"), "connect Socket-Mode async"},
		{"Raw", c.Raw("whatever"), "whatever"},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s:\n  得到 %q\n  期望 %q", tc.name, tc.got, tc.want)
		}
	}
}

// TestSendMsgBuilder 验证 SendMsg 构造器产出可被交换机识别的命令块。
func TestSendMsgBuilder(t *testing.T) {
	var c Cmd
	cmd := c.SendMsg(testUUID, ExecuteApp("playback", "/tmp/beep.wav"))
	if !strings.HasPrefix(cmd, "sendmsg "+testUUID) {
		t.Errorf("应以 sendmsg <uuid> 开头: %q", cmd)
	}
	if !strings.Contains(cmd, "execute-app-name: playback") {
		t.Errorf("缺少应用名: %q", cmd)
	}
	if !strings.Contains(cmd, "execute-app-arg: /tmp/beep.wav") {
		t.Errorf("缺少应用参数: %q", cmd)
	}
	// 构造器只写到最后一个头的 \r\n；结束整个命令块的空白行由
	// transport.SendCommand 统一补（它写 "%s\r\n\r\n"）。
	// 这里断言这个分工没被破坏：构造器不自己拼空行，避免出现两条空行。
	if !strings.HasSuffix(cmd, "\r\n") {
		t.Errorf("构造器应以单个 \r\n 结尾，实际尾部 %q", cmd)
	}
	if strings.HasSuffix(cmd, "\r\n\r\n") {
		t.Errorf("构造器不应自带空行（由传输层补），实际尾部 %q", cmd)
	}
}

// TestBuilderReliesOnTransportFraming 把"空行由传输层补"这一分工固化下来：
// 如果哪天构造器也拼空行，真机上会发出两条空行，命令块提前结束。
func TestBuilderReliesOnTransportFraming(t *testing.T) {
	var c Cmd
	cmd := c.SendMsg(testUUID, ExecuteApp("answer", ""))
	if strings.HasSuffix(cmd, "\n\n") || strings.HasSuffix(cmd, "\r\n\r\n") {
		t.Fatalf("构造器不应自带结束空行: %q", cmd)
	}
}
