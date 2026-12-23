/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package gates evaluates the gates a user declares on objects in the cluster
// (docs/scope.md §6.4): a CEL expression over one object that must be true before a node is
// touched and while a changed node is verified. It evaluates the expression that gives the time of
// the newest backup too (§8.5.4), over the same one object. Nothing here reads the cluster; the caller hands
// in the object.
package gates

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/cel-go/cel"
	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
)

// costLimit bounds what evaluating one expression may cost, in CEL's own units. A comparison of a
// status field costs a handful; this leaves room for searching a list of conditions and none for
// an expression that would hold up a reconcile.
const costLimit = 100_000

// maxPrograms bounds the cache of compiled expressions. A cluster has at most a few gates, so
// reaching it means expressions are being generated, and starting over is cheaper than tracking
// which are still in use.
const maxPrograms = 256

var (
	environment = sync.OnceValues(func() (*cel.Env, error) {
		return cel.NewEnv(cel.Variable("object", cel.DynType))
	})

	mu       sync.Mutex
	programs = map[string]cel.Program{}
)

// result is what an expression is for: what it may give, and what that is called in an error.
type kind struct {
	name  string
	types []*cel.Type
}

var (
	boolean = kind{"a boolean", []*cel.Type{cel.BoolType}}
	moment  = kind{"a time", []*cel.Type{cel.TimestampType, cel.StringType}}
)

// compile returns the program for expression, compiling it once. What the expression gives is
// checked against want every time: the same one may be written where something else is wanted.
func compile(expression string, want kind) (cel.Program, error) {
	mu.Lock()
	defer mu.Unlock()

	key := want.name + ": " + expression
	if prg, ok := programs[key]; ok {
		return prg, nil
	}

	env, err := environment()
	if err != nil {
		return nil, err
	}

	ast, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, fmt.Errorf("the expression does not compile: %w", issues.Err())
	}

	// An expression over fields of unknown type has no type either until it is evaluated.
	if out := ast.OutputType(); !out.IsExactType(cel.DynType) && !slices.ContainsFunc(want.types, out.IsExactType) {
		return nil, fmt.Errorf("the expression is a %s, not %s", out, want.name)
	}

	prg, err := env.Program(ast, cel.CostLimit(costLimit), cel.InterruptCheckFrequency(100))
	if err != nil {
		return nil, fmt.Errorf("the expression cannot be evaluated: %w", err)
	}

	if len(programs) >= maxPrograms {
		clear(programs)
	}

	programs[key] = prg

	return prg, nil
}

// Check compiles expression and reports why it can never be evaluated, without an object.
func Check(expression string) error {
	_, err := compile(expression, boolean)

	return err
}

// CheckTime is Check for an expression that gives a time.
func CheckTime(expression string) error {
	_, err := compile(expression, moment)

	return err
}

// Evaluate reports whether expression is true of object. Anything else is an error: an
// expression that does not compile, a field it reads that the object does not have, a result
// that is not a boolean, an evaluation that costs too much. The caller treats every error as a
// closed gate.
func Evaluate(ctx context.Context, expression string, object map[string]any) (bool, error) {
	out, err := evaluate(ctx, expression, boolean, object)
	if err != nil {
		return false, err
	}

	result, ok := out.(types.Bool)
	if !ok {
		return false, fmt.Errorf("the expression evaluated to a %s, not a boolean", out.Type().TypeName())
	}

	return bool(result), nil
}

// EvaluateTime is the time expression gives of object: a timestamp, or a string in RFC 3339.
// Anything else is an error, as for Evaluate. A string that is no time is not repeated in the
// error, because it ends up in status and the object may be one that holds secrets.
func EvaluateTime(ctx context.Context, expression string, object map[string]any) (time.Time, error) {
	out, err := evaluate(ctx, expression, moment, object)
	if err != nil {
		return time.Time{}, err
	}

	switch at := out.(type) {
	case types.Timestamp:
		return at.Time, nil
	case types.String:
		parsed, err := time.Parse(time.RFC3339, string(at))
		if err != nil {
			return time.Time{}, errors.New("the expression evaluated to a string that is not a time in RFC 3339, such as 2026-01-02T15:04:05Z")
		}

		return parsed, nil
	default:
		return time.Time{}, fmt.Errorf("the expression evaluated to a %s, not a time", out.Type().TypeName())
	}
}

func evaluate(ctx context.Context, expression string, want kind, object map[string]any) (ref.Val, error) {
	if object == nil {
		return nil, errors.New("there is no object to evaluate the expression on")
	}

	prg, err := compile(expression, want)
	if err != nil {
		return nil, err
	}

	out, _, err := prg.ContextEval(ctx, map[string]any{"object": object})
	if err != nil {
		return nil, fmt.Errorf("the expression could not be evaluated: %w", err)
	}

	return out, nil
}
