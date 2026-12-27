package coreglobals

import (
	"executor"
	"refdata"
	"utils"
)

func badGlobals() {
	_ = executor.ThisInstance // want "do not access global singleton executor.ThisInstance"
	_ = utils.InstanceConfig  // want "do not access global singleton utils.InstanceConfig"
	_ = refdata.Default()     // want "do not access global singleton refdata.Default"
}
