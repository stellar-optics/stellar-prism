// Package abi compares Soroban contract ABI specifications.
//
// The comparison is independent of the CLI so any tool that decodes contract
// specs (prism, stellar-xdr-lens, stellar-focus) can share the same
// compatibility rules.
package abi

import (
	"fmt"
	"strings"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// Spec is the grouped ABI of one contract.
type Spec struct {
	Functions []xdr.ScSpecFunctionV0
	Structs   []xdr.ScSpecUdtStructV0
	Unions    []xdr.ScSpecUdtUnionV0
	Enums     []xdr.ScSpecUdtEnumV0
	Errors    []xdr.ScSpecUdtErrorEnumV0
	Events    []xdr.ScSpecEventV0
}

// Classification says whether a change can break a consumer of decoded output.
type Classification string

const (
	Compatible Classification = "compatible"
	Breaking   Classification = "breaking"
)

// Change is one difference between two contract specs.
type Change struct {
	Category       string         `json:"category"`
	Name           string         `json:"name"`
	Action         string         `json:"action"`
	Detail         string         `json:"detail,omitempty"`
	Classification Classification `json:"classification"`
}

// Report is the ordered list of differences. An empty report means the two
// interfaces are compatible and unchanged.
type Report struct {
	Changes []Change `json:"changes"`
}

// Breaking reports whether any change is classified as breaking.
func (r Report) Breaking() bool {
	for _, c := range r.Changes {
		if c.Classification == Breaking {
			return true
		}
	}
	return false
}

// Diff compares an old and a new spec and classifies every change.
func Diff(oldSpec, newSpec *Spec) Report {
	if oldSpec == nil {
		oldSpec = &Spec{}
	}
	if newSpec == nil {
		newSpec = &Spec{}
	}
	var r Report
	r.diffFunctions(oldSpec.Functions, newSpec.Functions)
	r.diffStructs(oldSpec.Structs, newSpec.Structs)
	r.diffUnions(oldSpec.Unions, newSpec.Unions)
	r.diffEnums(oldSpec.Enums, newSpec.Enums)
	r.diffErrors(oldSpec.Errors, newSpec.Errors)
	r.diffEvents(oldSpec.Events, newSpec.Events)
	return r
}

func (r *Report) add(category, name, action, detail string, cls Classification) {
	r.Changes = append(r.Changes, Change{Category: category, Name: name, Action: action, Detail: detail, Classification: cls})
}

func (r *Report) diffFunctions(oldFns, newFns []xdr.ScSpecFunctionV0) {
	newByName := make(map[string]xdr.ScSpecFunctionV0, len(newFns))
	for _, fn := range newFns {
		newByName[string(fn.Name)] = fn
	}
	oldByName := make(map[string]xdr.ScSpecFunctionV0, len(oldFns))
	for _, fn := range oldFns {
		oldByName[string(fn.Name)] = fn
		nf, ok := newByName[string(fn.Name)]
		if !ok {
			r.add("function", string(fn.Name), "removed", "", Breaking)
			continue
		}
		detail := functionChangeDetail(fn, nf)
		if detail != "" {
			r.add("function", string(fn.Name), "changed", detail, Breaking)
		}
	}
	for _, fn := range newFns {
		if _, ok := oldByName[string(fn.Name)]; !ok {
			r.add("function", string(fn.Name), "added", functionSignature(fn), Compatible)
		}
	}
}

func functionChangeDetail(oldFn, newFn xdr.ScSpecFunctionV0) string {
	var parts []string
	if len(oldFn.Inputs) != len(newFn.Inputs) {
		parts = append(parts, fmt.Sprintf("inputs %d -> %d", len(oldFn.Inputs), len(newFn.Inputs)))
	}
	for i := 0; i < len(oldFn.Inputs) && i < len(newFn.Inputs); i++ {
		oldIn, newIn := oldFn.Inputs[i], newFn.Inputs[i]
		if oldIn.Name != newIn.Name {
			parts = append(parts, fmt.Sprintf("input %d name %s -> %s", i, oldIn.Name, newIn.Name))
		}
		if oldType, newType := TypeString(oldIn.Type), TypeString(newIn.Type); oldType != newType {
			parts = append(parts, fmt.Sprintf("input %s type %s -> %s", oldIn.Name, oldType, newType))
		}
	}
	if len(oldFn.Outputs) != len(newFn.Outputs) {
		parts = append(parts, fmt.Sprintf("returns %d -> %d values", len(oldFn.Outputs), len(newFn.Outputs)))
	} else {
		for i := range oldFn.Outputs {
			if oldType, newType := TypeString(oldFn.Outputs[i]), TypeString(newFn.Outputs[i]); oldType != newType {
				parts = append(parts, fmt.Sprintf("return %d type %s -> %s", i, oldType, newType))
			}
		}
	}
	return strings.Join(parts, "; ")
}

func functionSignature(fn xdr.ScSpecFunctionV0) string {
	var b strings.Builder
	b.WriteString(string(fn.Name))
	b.WriteByte('(')
	for i, input := range fn.Inputs {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(input.Name)
		b.WriteString(": ")
		b.WriteString(TypeString(input.Type))
	}
	b.WriteString(")")
	return b.String()
}

func (r *Report) diffStructs(oldItems, newItems []xdr.ScSpecUdtStructV0) {
	newByName := make(map[string]xdr.ScSpecUdtStructV0, len(newItems))
	for _, item := range newItems {
		newByName[item.Name] = item
	}
	oldByName := make(map[string]xdr.ScSpecUdtStructV0, len(oldItems))
	for _, item := range oldItems {
		oldByName[item.Name] = item
		ni, ok := newByName[item.Name]
		if !ok {
			r.add("struct", item.Name, "removed", "", Breaking)
			continue
		}
		newFields := make(map[string]xdr.ScSpecUdtStructFieldV0, len(ni.Fields))
		for _, f := range ni.Fields {
			newFields[f.Name] = f
		}
		oldFields := make(map[string]xdr.ScSpecUdtStructFieldV0, len(item.Fields))
		for _, f := range item.Fields {
			oldFields[f.Name] = f
			nf, ok := newFields[f.Name]
			if !ok {
				r.add("struct", item.Name+"."+f.Name, "field_removed", TypeString(f.Type), Breaking)
				continue
			}
			if oldType, newType := TypeString(f.Type), TypeString(nf.Type); oldType != newType {
				r.add("struct", item.Name+"."+f.Name, "field_changed", oldType+" -> "+newType, Breaking)
			}
		}
		for _, f := range ni.Fields {
			if _, ok := oldFields[f.Name]; !ok {
				r.add("struct", item.Name+"."+f.Name, "field_added", TypeString(f.Type), Compatible)
			}
		}
	}
	for _, item := range newItems {
		if _, ok := oldByName[item.Name]; !ok {
			r.add("struct", item.Name, "added", "", Compatible)
		}
	}
}

func unionCases(item xdr.ScSpecUdtUnionV0) map[string]string {
	cases := make(map[string]string, len(item.Cases))
	for _, c := range item.Cases {
		switch c.Kind {
		case xdr.ScSpecUdtUnionCaseV0KindScSpecUdtUnionCaseVoidV0:
			if c.VoidCase != nil {
				cases[c.VoidCase.Name] = ""
			}
		case xdr.ScSpecUdtUnionCaseV0KindScSpecUdtUnionCaseTupleV0:
			if c.TupleCase != nil {
				types := make([]string, 0, len(c.TupleCase.Type))
				for _, t := range c.TupleCase.Type {
					types = append(types, TypeString(t))
				}
				cases[c.TupleCase.Name] = "(" + strings.Join(types, ", ") + ")"
			}
		}
	}
	return cases
}

func (r *Report) diffUnions(oldItems, newItems []xdr.ScSpecUdtUnionV0) {
	newByName := make(map[string]xdr.ScSpecUdtUnionV0, len(newItems))
	for _, item := range newItems {
		newByName[item.Name] = item
	}
	oldByName := make(map[string]xdr.ScSpecUdtUnionV0, len(oldItems))
	for _, item := range oldItems {
		oldByName[item.Name] = item
		ni, ok := newByName[item.Name]
		if !ok {
			r.add("union", item.Name, "removed", "", Breaking)
			continue
		}
		oldCases, newCases := unionCases(item), unionCases(ni)
		for name, oldShape := range oldCases {
			newShape, ok := newCases[name]
			if !ok {
				r.add("union", item.Name+"."+name, "variant_removed", oldShape, Breaking)
				continue
			}
			if oldShape != newShape {
				r.add("union", item.Name+"."+name, "variant_changed", oldShape+" -> "+newShape, Breaking)
			}
		}
		for name, newShape := range newCases {
			if _, ok := oldCases[name]; !ok {
				r.add("union", item.Name+"."+name, "variant_added", newShape, Compatible)
			}
		}
	}
	for _, item := range newItems {
		if _, ok := oldByName[item.Name]; !ok {
			r.add("union", item.Name, "added", "", Compatible)
		}
	}
}

func enumCases(item xdr.ScSpecUdtEnumV0) map[string]uint32 {
	cases := make(map[string]uint32, len(item.Cases))
	for _, c := range item.Cases {
		cases[c.Name] = uint32(c.Value)
	}
	return cases
}

func (r *Report) diffEnums(oldItems, newItems []xdr.ScSpecUdtEnumV0) {
	newByName := make(map[string]xdr.ScSpecUdtEnumV0, len(newItems))
	for _, item := range newItems {
		newByName[item.Name] = item
	}
	oldByName := make(map[string]xdr.ScSpecUdtEnumV0, len(oldItems))
	for _, item := range oldItems {
		oldByName[item.Name] = item
		ni, ok := newByName[item.Name]
		if !ok {
			r.add("enum", item.Name, "removed", "", Breaking)
			continue
		}
		oldCases, newCases := enumCases(item), enumCases(ni)
		for name, oldValue := range oldCases {
			newValue, ok := newCases[name]
			if !ok {
				r.add("enum", item.Name+"."+name, "variant_removed", fmt.Sprintf("value %d", oldValue), Breaking)
				continue
			}
			if oldValue != newValue {
				r.add("enum", item.Name+"."+name, "variant_changed", fmt.Sprintf("value %d -> %d", oldValue, newValue), Breaking)
			}
		}
		for name, newValue := range newCases {
			if _, ok := oldCases[name]; !ok {
				r.add("enum", item.Name+"."+name, "variant_added", fmt.Sprintf("value %d", newValue), Compatible)
			}
		}
	}
	for _, item := range newItems {
		if _, ok := oldByName[item.Name]; !ok {
			r.add("enum", item.Name, "added", "", Compatible)
		}
	}
}

func errorCases(item xdr.ScSpecUdtErrorEnumV0) map[string]uint32 {
	cases := make(map[string]uint32, len(item.Cases))
	for _, c := range item.Cases {
		cases[c.Name] = uint32(c.Value)
	}
	return cases
}

func (r *Report) diffErrors(oldItems, newItems []xdr.ScSpecUdtErrorEnumV0) {
	newByName := make(map[string]xdr.ScSpecUdtErrorEnumV0, len(newItems))
	for _, item := range newItems {
		newByName[item.Name] = item
	}
	oldByName := make(map[string]xdr.ScSpecUdtErrorEnumV0, len(oldItems))
	for _, item := range oldItems {
		oldByName[item.Name] = item
		ni, ok := newByName[item.Name]
		if !ok {
			r.add("error", item.Name, "removed", "", Breaking)
			continue
		}
		oldCases, newCases := errorCases(item), errorCases(ni)
		for name, oldValue := range oldCases {
			newValue, ok := newCases[name]
			if !ok {
				r.add("error", item.Name+"."+name, "code_removed", fmt.Sprintf("value %d", oldValue), Breaking)
				continue
			}
			if oldValue != newValue {
				r.add("error", item.Name+"."+name, "code_changed", fmt.Sprintf("value %d -> %d", oldValue, newValue), Breaking)
			}
		}
		for name, newValue := range newCases {
			if _, ok := oldCases[name]; !ok {
				r.add("error", item.Name+"."+name, "code_added", fmt.Sprintf("value %d", newValue), Compatible)
			}
		}
	}
	for _, item := range newItems {
		if _, ok := oldByName[item.Name]; !ok {
			r.add("error", item.Name, "added", "", Compatible)
		}
	}
}

func eventSignature(e xdr.ScSpecEventV0) string {
	parts := make([]string, 0, len(e.Params))
	for _, p := range e.Params {
		loc := "data"
		if p.Location == xdr.ScSpecEventParamLocationV0ScSpecEventParamLocationTopicList {
			loc = "topic"
		}
		parts = append(parts, fmt.Sprintf("%s:%s:%s", p.Name, TypeString(p.Type), loc))
	}
	return fmt.Sprintf("data_format=%s params=[%s]", e.DataFormat, strings.Join(parts, ", "))
}

func (r *Report) diffEvents(oldItems, newItems []xdr.ScSpecEventV0) {
	newByName := make(map[string]xdr.ScSpecEventV0, len(newItems))
	for _, item := range newItems {
		newByName[string(item.Name)] = item
	}
	oldByName := make(map[string]xdr.ScSpecEventV0, len(oldItems))
	for _, item := range oldItems {
		oldByName[string(item.Name)] = item
		ni, ok := newByName[string(item.Name)]
		if !ok {
			r.add("event", string(item.Name), "removed", "", Breaking)
			continue
		}
		if oldSig, newSig := eventSignature(item), eventSignature(ni); oldSig != newSig {
			r.add("event", string(item.Name), "changed", oldSig+" -> "+newSig, Breaking)
		}
	}
	for _, item := range newItems {
		if _, ok := oldByName[string(item.Name)]; !ok {
			r.add("event", string(item.Name), "added", eventSignature(item), Compatible)
		}
	}
}

// TypeString renders an ScSpecTypeDef in Soroban's familiar type syntax.
func TypeString(t xdr.ScSpecTypeDef) string {
	switch t.Type {
	case xdr.ScSpecTypeScSpecTypeVal:
		return "Val"
	case xdr.ScSpecTypeScSpecTypeBool:
		return "Bool"
	case xdr.ScSpecTypeScSpecTypeVoid:
		return "()"
	case xdr.ScSpecTypeScSpecTypeError:
		return "Error"
	case xdr.ScSpecTypeScSpecTypeU32:
		return "u32"
	case xdr.ScSpecTypeScSpecTypeI32:
		return "i32"
	case xdr.ScSpecTypeScSpecTypeU64:
		return "u64"
	case xdr.ScSpecTypeScSpecTypeI64:
		return "i64"
	case xdr.ScSpecTypeScSpecTypeTimepoint:
		return "Timepoint"
	case xdr.ScSpecTypeScSpecTypeDuration:
		return "Duration"
	case xdr.ScSpecTypeScSpecTypeU128:
		return "u128"
	case xdr.ScSpecTypeScSpecTypeI128:
		return "i128"
	case xdr.ScSpecTypeScSpecTypeU256:
		return "u256"
	case xdr.ScSpecTypeScSpecTypeI256:
		return "i256"
	case xdr.ScSpecTypeScSpecTypeBytes:
		return "Bytes"
	case xdr.ScSpecTypeScSpecTypeString:
		return "String"
	case xdr.ScSpecTypeScSpecTypeSymbol:
		return "Symbol"
	case xdr.ScSpecTypeScSpecTypeAddress:
		return "Address"
	case xdr.ScSpecTypeScSpecTypeMuxedAddress:
		return "MuxedAddress"
	case xdr.ScSpecTypeScSpecTypeOption:
		if t.Option == nil {
			return "Option<?>"
		}
		return "Option<" + TypeString(t.Option.ValueType) + ">"
	case xdr.ScSpecTypeScSpecTypeResult:
		if t.Result == nil {
			return "Result<?, ?>"
		}
		return "Result<" + TypeString(t.Result.OkType) + ", " + TypeString(t.Result.ErrorType) + ">"
	case xdr.ScSpecTypeScSpecTypeVec:
		if t.Vec == nil {
			return "Vec<?>"
		}
		return "Vec<" + TypeString(t.Vec.ElementType) + ">"
	case xdr.ScSpecTypeScSpecTypeMap:
		if t.Map == nil {
			return "Map<?, ?>"
		}
		return "Map<" + TypeString(t.Map.KeyType) + ", " + TypeString(t.Map.ValueType) + ">"
	case xdr.ScSpecTypeScSpecTypeTuple:
		if t.Tuple == nil {
			return "(?)"
		}
		parts := make([]string, 0, len(t.Tuple.ValueTypes))
		for _, typ := range t.Tuple.ValueTypes {
			parts = append(parts, TypeString(typ))
		}
		return "(" + strings.Join(parts, ", ") + ")"
	case xdr.ScSpecTypeScSpecTypeBytesN:
		if t.BytesN == nil {
			return "BytesN<?>"
		}
		return fmt.Sprintf("BytesN<%d>", t.BytesN.N)
	case xdr.ScSpecTypeScSpecTypeUdt:
		if t.Udt == nil {
			return "<?>"
		}
		return t.Udt.Name
	default:
		return t.Type.String()
	}
}
