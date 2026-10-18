package main

import (
	"encoding/binary"
	"math"
	"time"
)

const frameDur = 20 * time.Millisecond // the browser sends 20ms frames

type vadEvent int

const (
	vadNone vadEvent = iota
	vadStart
	vadEnd
)

// vad is an energy-based voice activity detector. While idle it keeps a short
// preroll so the onset of speech is not clipped, and only speech (plus that
// preroll) is forwarded upstream.
type vad struct {
	threshold     float64
	onsetFrames   int
	silenceFrames int
	prerollFrames int

	speaking    bool
	loud, quiet int
	preroll     [][]byte
}

func newVAD(threshold float64, silence time.Duration) *vad {
	return &vad{
		threshold:     threshold,
		onsetFrames:   3, // 60ms above threshold
		silenceFrames: int(silence / frameDur),
		prerollFrames: int(300 * time.Millisecond / frameDur),
	}
}

// push feeds one PCM16 frame and returns the event it caused, if any, and the
// frames that should be sent upstream now.
func (v *vad) push(pcm []byte) (vadEvent, [][]byte) {
	voiced := rms(pcm) > v.threshold
	if !v.speaking {
		v.preroll = append(v.preroll, pcm)
		if len(v.preroll) > v.prerollFrames {
			v.preroll = v.preroll[1:]
		}
		if !voiced {
			v.loud = 0
			return vadNone, nil
		}
		if v.loud++; v.loud < v.onsetFrames {
			return vadNone, nil
		}
		out := v.preroll
		v.speaking, v.quiet, v.preroll = true, 0, nil
		return vadStart, out
	}
	if voiced {
		v.quiet = 0
	} else if v.quiet++; v.quiet >= v.silenceFrames {
		v.speaking, v.loud = false, 0
		return vadEnd, [][]byte{pcm}
	}
	return vadNone, [][]byte{pcm}
}

func rms(pcm []byte) float64 {
	n := len(pcm) / 2
	if n == 0 {
		return 0
	}
	var sum float64
	for i := 0; i < n; i++ {
		s := float64(int16(binary.LittleEndian.Uint16(pcm[2*i:]))) / 0x8000
		sum += s * s
	}
	return math.Sqrt(sum / float64(n))
}
