package androidvoicemails

import (
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/recordingupload"
)

type State = recordingupload.State

var OpenState = recordingupload.OpenState

func DefaultStateFile() string {
	return common.DefaultStateFile("android-voicemails-upload-state.sqlite")
}
