// Copyright 2026 TiKV Project Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package errs

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pingcap/errors"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m)
}

type uncomparableError []error

func (uncomparableError) Error() string { return "uncomparable error" }

func TestIsUnimplemented(t *testing.T) {
	re := require.New(t)
	unimpErr := status.Error(codes.Unimplemented, "unknown method QueryRegion for service pdpb.PD")

	re.False(IsUnimplemented(nil))
	re.True(IsUnimplemented(unimpErr))
	re.True(IsUnimplemented(errors.WithStack(unimpErr)))
	re.True(IsUnimplemented(errors.Annotate(unimpErr, "router stream failed")))
	re.True(IsUnimplemented(fmt.Errorf("wrapped: %w", unimpErr)))
	re.False(IsUnimplemented(status.Error(codes.Unavailable, "unavailable")))
	re.False(IsUnimplemented(errors.WithStack(ErrClientRouterConnectionTimeout)))
	re.False(IsUnimplemented(uncomparableError{errors.New("inner")}))
}
