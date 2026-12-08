// Copyright 2022 TiKV Project Authors.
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

// Copyright 2014-2022 Google Inc.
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

package btree

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"reflect"
	"slices"
	"sort"
	"sync"
	"testing"

	"go.uber.org/goleak"

	"github.com/tikv/pd/pkg/utils/syncutil"
	"github.com/tikv/pd/pkg/utils/testutil"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(testutil.WaitForEtcdConnections(m), testutil.LeakOptions...)
}

// perm returns a random permutation of n Int items in the range [0, n).
func perm(n int) (out []Int) {
	for _, v := range rand.Perm(n) {
		out = append(out, Int(v))
	}
	return
}

// rang returns an ordered list of Int items in the range [0, n).
func rang(n int) (out []Int) {
	for i := range n {
		out = append(out, Int(i))
	}
	return
}

// all extracts all items from a tree in order as a slice.
func all[T Item[T]](t *BTreeG[T]) (out []T) {
	t.Ascend(func(a T) bool {
		out = append(out, a)
		return true
	})
	return
}

// rangerev returns a reversed ordered list of Int items in the range [0, n).
func rangrev(n int) (out []Int) {
	for i := n - 1; i >= 0; i-- {
		out = append(out, Int(i))
	}
	return
}

// allrev extracts all items from a tree in reverse order as a slice.
func allrev[T Item[T]](t *BTreeG[T]) (out []T) {
	t.Descend(func(a T) bool {
		out = append(out, a)
		return true
	})
	return
}

func assertEq(t *testing.T, desc string, got, need any) {
	if !reflect.DeepEqual(need, got) {
		t.Fatalf("%s failed: need %T %v, but got %T %v", desc, need, need, got, got)
	}
}

var btreeDegree = flag.Int("degree", 32, "B-Tree degree")

func TestBTreeSizeInfo(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	const treeSize = 10000
	for _, item := range perm(treeSize) {
		tr.ReplaceOrInsert(item)
		assertEq(t, "root length", tr.getRootLength(), tr.Len())
		min, _ := tr.Min()
		assertEq(t, "check min", tr.GetAt(0), min)
		max, _ := tr.Max()
		assertEq(t, "check max", tr.GetAt(tr.Len()-1), max)
	}
	for k := range treeSize {
		assertEq(t, "get k-th", tr.GetAt(k), Int(k))
	}
	for x := range Int(treeSize) {
		y, rk := tr.GetWithIndex(x)
		assertEq(t, "get", y, x)
		assertEq(t, "get rank", rk, int(x))
	}

	// get rank of maxElt + 1
	{
		y, rk := tr.GetWithIndex(treeSize + 1)
		assertEq(t, "get max+1", y, Int(0))
		assertEq(t, "get max+1 rank", rk, tr.Len())
	}

	// delete x if x % 3 == 0
	for _, item := range perm(treeSize) {
		if item%3 != 0 {
			tr.Delete(item)
		}
		assertEq(t, "after delete root length", tr.getRootLength(), tr.Len())
		min, _ := tr.Min()
		assertEq(t, "after delete check min", tr.GetAt(0), min)
		max, _ := tr.Max()
		assertEq(t, "after delete check max", tr.GetAt(tr.Len()-1), max)
	}
	for k := range treeSize / 3 {
		assertEq(t, "after delete get k-th", tr.GetAt(k), Int(3*k))
	}
	for x := range Int(treeSize) {
		y, rk := tr.GetWithIndex(x)
		if x%3 == 0 {
			assertEq(t, "after delete get", y, x)
			assertEq(t, "after delete get rank", rk, int(x/3))
		} else {
			assertEq(t, "after delete get nil", y, Int(0))
			assertEq(t, "after delete get nil rank", rk, int(x/3+1))
		}
	}

	// delete max until tr.Len() <= 100
	for tr.Len() > 100 {
		tr.DeleteMax()
		assertEq(t, "delete max root length", tr.getRootLength(), tr.Len())
		min, _ := tr.Min()
		assertEq(t, "delete max check min", tr.GetAt(0), min)
		max, _ := tr.Max()
		assertEq(t, "delete max check max", tr.GetAt(tr.Len()-1), max)
	}
	for k := 0; k < treeSize/3 && k < 100; k++ {
		assertEq(t, "delete max get k-th", tr.GetAt(k), Int(3*k))
	}
	for x := Int(0); x < treeSize && x < 300; x++ {
		y, rk := tr.GetWithIndex(x)
		if x%3 == 0 {
			assertEq(t, "delete max get", y, x)
			assertEq(t, "delete max get rank", rk, int(x/3))
		} else {
			assertEq(t, "delete max get nil", y, Int(0))
			assertEq(t, "delete max get nil rank", rk, int(x/3+1))
		}
	}
}

func TestBTreeG(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	const treeSize = 10000
	for range 10 {
		if min, found := tr.Min(); found {
			t.Fatalf("empty min, got %+v", min)
		}
		if max, found := tr.Max(); found {
			t.Fatalf("empty max, got %+v", max)
		}
		for _, item := range perm(treeSize) {
			if _, found := tr.ReplaceOrInsert(item); found {
				t.Fatal("insert found item", item)
			}
		}
		for _, item := range perm(treeSize) {
			if _, found := tr.ReplaceOrInsert(item); !found {
				t.Fatal("insert didn't find item", item)
			}
		}
		if min, found := tr.Min(); !found || min != Int(0) {
			t.Fatalf("min: want %+v, got %+v", Int(0), min)
		}
		if max, found := tr.Max(); !found || max != Int(treeSize-1) {
			t.Fatalf("max: want %+v, got %+v", Int(treeSize-1), max)
		}
		got := all(tr)
		want := rang(treeSize)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("mismatch:\n got: %v\nwant: %v", got, want)
		}

		gotrev := allrev(tr)
		wantrev := rangrev(treeSize)
		if !reflect.DeepEqual(gotrev, wantrev) {
			t.Fatalf("mismatch:\n got: %v\nwant: %v", got, want)
		}

		for _, item := range perm(treeSize) {
			if _, found := tr.Delete(item); !found {
				t.Fatalf("didn't find %v", item)
			}
		}
		if got = all(tr); len(got) > 0 {
			t.Fatalf("some left!: %v", got)
		}
	}
}

func ExampleBTreeG() {
	tr := NewG[Int](*btreeDegree)
	for i := range Int(10) {
		tr.ReplaceOrInsert(i)
	}
	fmt.Println("len:       ", tr.Len())
	v, ok := tr.Get(3)
	fmt.Println("get3:      ", v, ok)
	v, ok = tr.Get(100)
	fmt.Println("get100:    ", v, ok)
	v, ok = tr.Delete(4)
	fmt.Println("del4:      ", v, ok)
	v, ok = tr.Delete(100)
	fmt.Println("del100:    ", v, ok)
	v, ok = tr.ReplaceOrInsert(5)
	fmt.Println("replace5:  ", v, ok)
	v, ok = tr.ReplaceOrInsert(100)
	fmt.Println("replace100:", v, ok)
	v, ok = tr.Min()
	fmt.Println("min:       ", v, ok)
	v, ok = tr.DeleteMin()
	fmt.Println("delmin:    ", v, ok)
	v, ok = tr.Max()
	fmt.Println("max:       ", v, ok)
	v, ok = tr.DeleteMax()
	fmt.Println("delmax:    ", v, ok)
	fmt.Println("len:       ", tr.Len())
	// Output:
	// len:        10
	// get3:       3 true
	// get100:     0 false
	// del4:       4 true
	// del100:     0 false
	// replace5:   5 true
	// replace100: 0 false
	// min:        0 true
	// delmin:     0 true
	// max:        100 true
	// delmax:     100 true
	// len:        8
}

func TestDeleteIfG(t *testing.T) {
	for _, degree := range []int{2, 32, 64} {
		t.Run(fmt.Sprintf("degree-%d", degree), func(t *testing.T) {
			tr := NewG[Int](degree)
			for _, value := range perm(257) {
				tr.ReplaceOrInsert(value)
			}
			clone := tr.Clone()
			for _, value := range perm(257) {
				before := all(tr)
				calls := 0
				_, removed := tr.DeleteIf(value, func(Int) bool {
					calls++
					return false
				})
				assertEq(t, "rejected removal", removed, false)
				assertEq(t, "one predicate call", calls, 1)
				assertEq(t, "rejected contents", all(tr), before)
				got, removed := tr.DeleteIf(value, func(current Int) bool {
					calls++
					return current == value
				})
				assertEq(t, "accepted removal", removed, true)
				assertEq(t, "removed value", got, value)
				assertEq(t, "one accepted predicate call", calls, 2)
				tr.DeleteIf(value, func(Int) bool {
					t.Fatal("absent keys must not call the predicate")
					return true
				})
				assertEq(t, "length after removal", tr.Len(), len(before)-1)
				assertEq(t, "subtree lengths", tr.getRootLength(), tr.Len())
				for i, item := range all(tr) {
					assertEq(t, "item index", tr.GetAt(i), item)
				}
				assertEq(t, "clone contents", all(clone), rang(257))
			}
		})
	}
}

func TestDeleteMinG(t *testing.T) {
	tr := NewG[Int](3)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	for v, found := tr.DeleteMin(); found; v, found = tr.DeleteMin() {
		got = append(got, v)
	}
	if want := rang(100); !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestDeleteMaxG(t *testing.T) {
	tr := NewG[Int](3)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	for v, found := tr.DeleteMax(); found; v, found = tr.DeleteMax() {
		got = append(got, v)
	}
	// Reverse our list.
	for i := range len(got) / 2 {
		got[i], got[len(got)-i-1] = got[len(got)-i-1], got[i]
	}
	if want := rang(100); !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestAscendRangeG(t *testing.T) {
	tr := NewG[Int](2)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.AscendRange(Int(40), Int(60), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rang(100)[40:60]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.AscendRange(Int(40), Int(60), func(a Int) bool {
		if a > 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rang(100)[40:51]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestDescendRangeG(t *testing.T) {
	tr := NewG[Int](2)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.DescendRange(Int(60), Int(40), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[39:59]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendrange:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.DescendRange(Int(60), Int(40), func(a Int) bool {
		if a < 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[39:50]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestAscendLessThanG(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.AscendLessThan(Int(60), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rang(100)[:60]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.AscendLessThan(Int(60), func(a Int) bool {
		if a > 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rang(100)[:51]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestDescendLessOrEqualG(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.DescendLessOrEqual(Int(40), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[59:]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendlessorequal:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.DescendLessOrEqual(Int(60), func(a Int) bool {
		if a < 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[39:50]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendlessorequal:\n got: %v\nwant: %v", got, want)
	}
}

func TestAscendGreaterOrEqualG(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.AscendGreaterOrEqual(Int(40), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rang(100)[40:]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.AscendGreaterOrEqual(Int(40), func(a Int) bool {
		if a > 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rang(100)[40:51]; !reflect.DeepEqual(got, want) {
		t.Fatalf("ascendrange:\n got: %v\nwant: %v", got, want)
	}
}

func TestAscendFromFloorG(t *testing.T) {
	for _, degree := range []int{2, 32, 64} {
		for _, count := range []int{0, 1, 2, 17, 129, 260} {
			t.Run(fmt.Sprintf("degree-%d/items-%d", degree, count), func(t *testing.T) {
				tr := NewG[Int](degree)
				items := make([]Int, count)
				for i := range items {
					items[i] = Int(2*i + 1)
					tr.ReplaceOrInsert(items[i])
				}
				for pivot := Int(0); pivot <= Int(2*count+2); pivot++ {
					start := sort.Search(len(items), func(i int) bool { return items[i] >= pivot })
					if start > 0 && (start == len(items) || items[start] != pivot) {
						start--
					}
					for _, limit := range []int{0, 1, 7, count + 1} {
						var got []Int
						tr.AscendFromFloor(pivot, func(value Int) bool {
							if len(got) == limit {
								return false
							}
							got = append(got, value)
							return true
						})
						end := start + limit
						if end > len(items) {
							end = len(items)
						}
						want := items[start:end]
						if !slices.Equal(got, want) {
							t.Fatalf("pivot %d limit %d: got %v, want %v", pivot, limit, got, want)
						}
					}
				}
			})
		}
	}
}

func TestDescendGreaterThanG(t *testing.T) {
	tr := NewG[Int](*btreeDegree)
	for _, v := range perm(100) {
		tr.ReplaceOrInsert(v)
	}
	var got []Int
	tr.DescendGreaterThan(Int(40), func(a Int) bool {
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[:59]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendgreaterthan:\n got: %v\nwant: %v", got, want)
	}
	got = got[:0]
	tr.DescendGreaterThan(Int(40), func(a Int) bool {
		if a < 50 {
			return false
		}
		got = append(got, a)
		return true
	})
	if want := rangrev(100)[:50]; !reflect.DeepEqual(got, want) {
		t.Fatalf("descendgreaterthan:\n got: %v\nwant: %v", got, want)
	}
}

const benchmarkTreeSize = 10000

func BenchmarkInsert(b *testing.B) {
	insertP := perm(benchmarkTreeSize)

	var tr *BTreeG[Int]
	i := len(insertP)
	for b.Loop() {
		if i == len(insertP) {
			tr = NewG[Int](*btreeDegree)
			i = 0
		}
		tr.ReplaceOrInsert(insertP[i])
		i++
	}
}

func BenchmarkSeek(b *testing.B) {
	b.StopTimer()
	size := 100000
	insertP := perm(size)
	tr := NewG[Int](*btreeDegree)
	for _, item := range insertP {
		tr.ReplaceOrInsert(item)
	}
	b.StartTimer()

	for i := range b.N {
		tr.AscendGreaterOrEqual(Int(i%size), func(_ Int) bool { return false })
	}
}

func BenchmarkDeleteInsert(b *testing.B) {
	b.StopTimer()
	insertP := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, item := range insertP {
		tr.ReplaceOrInsert(item)
	}
	b.StartTimer()
	for i := range b.N {
		tr.Delete(insertP[i%benchmarkTreeSize])
		tr.ReplaceOrInsert(insertP[i%benchmarkTreeSize])
	}
}

func BenchmarkDeleteInsertCloneOnce(b *testing.B) {
	b.StopTimer()
	insertP := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, item := range insertP {
		tr.ReplaceOrInsert(item)
	}
	tr = tr.Clone()
	b.StartTimer()
	for i := range b.N {
		tr.Delete(insertP[i%benchmarkTreeSize])
		tr.ReplaceOrInsert(insertP[i%benchmarkTreeSize])
	}
}

func BenchmarkDeleteInsertCloneEachTime(b *testing.B) {
	b.StopTimer()
	insertP := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, item := range insertP {
		tr.ReplaceOrInsert(item)
	}
	b.StartTimer()
	for i := range b.N {
		tr = tr.Clone()
		tr.Delete(insertP[i%benchmarkTreeSize])
		tr.ReplaceOrInsert(insertP[i%benchmarkTreeSize])
	}
}

func BenchmarkDelete(b *testing.B) {
	insertP := perm(benchmarkTreeSize)
	removeP := perm(benchmarkTreeSize)

	var tr *BTreeG[Int]
	i := len(removeP)
	for b.Loop() {
		if i == len(removeP) {
			b.StopTimer()
			tr = NewG[Int](*btreeDegree)
			for _, v := range insertP {
				tr.ReplaceOrInsert(v)
			}
			i = 0
			b.StartTimer()
		}
		tr.Delete(removeP[i])
		i++
		if i == len(removeP) && tr.Len() > 0 {
			panic(tr.Len())
		}
	}
}

func BenchmarkGet(b *testing.B) {
	insertP := perm(benchmarkTreeSize)
	removeP := perm(benchmarkTreeSize)

	var tr *BTreeG[Int]
	i := len(removeP)
	for b.Loop() {
		if i == len(removeP) {
			b.StopTimer()
			tr = NewG[Int](*btreeDegree)
			for _, v := range insertP {
				tr.ReplaceOrInsert(v)
			}
			i = 0
			b.StartTimer()
		}
		tr.Get(removeP[i])
		i++
	}
}

func BenchmarkGetCloneEachTime(b *testing.B) {
	insertP := perm(benchmarkTreeSize)
	removeP := perm(benchmarkTreeSize)

	var tr *BTreeG[Int]
	i := len(removeP)
	for b.Loop() {
		if i == len(removeP) {
			b.StopTimer()
			tr = NewG[Int](*btreeDegree)
			for _, v := range insertP {
				tr.ReplaceOrInsert(v)
			}
			i = 0
			b.StartTimer()
		}
		tr = tr.Clone()
		tr.Get(removeP[i])
		i++
	}
}

type byInts []Int

func (a byInts) Len() int {
	return len(a)
}

func (a byInts) Less(i, j int) bool {
	return a[i] < a[j]
}

func (a byInts) Swap(i, j int) {
	a[i], a[j] = a[j], a[i]
}

func BenchmarkAscend(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := 0
		tr.Ascend(func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j++
			return true
		})
	}
}

func BenchmarkDescend(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := len(arr) - 1
		tr.Descend(func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j--
			return true
		})
	}
}

func BenchmarkAscendRange(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := 100
		tr.AscendRange(Int(100), arr[len(arr)-100], func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j++
			return true
		})
		if j != len(arr)-100 {
			b.Fatalf("expected: %v, got %v", len(arr)-100, j)
		}
	}
}

func BenchmarkDescendRange(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := len(arr) - 100
		tr.DescendRange(arr[len(arr)-100], Int(100), func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j--
			return true
		})
		if j != 100 {
			b.Fatalf("expected: %v, got %v", len(arr)-100, j)
		}
	}
}

func BenchmarkAscendGreaterOrEqual(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := 100
		k := 0
		tr.AscendGreaterOrEqual(Int(100), func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j++
			k++
			return true
		})
		if j != len(arr) {
			b.Fatalf("expected: %v, got %v", len(arr), j)
		}
		if k != len(arr)-100 {
			b.Fatalf("expected: %v, got %v", len(arr)-100, k)
		}
	}
}

func BenchmarkDescendLessOrEqual(b *testing.B) {
	arr := perm(benchmarkTreeSize)
	tr := NewG[Int](*btreeDegree)
	for _, v := range arr {
		tr.ReplaceOrInsert(v)
	}
	sort.Sort(byInts(arr))

	for b.Loop() {
		j := len(arr) - 100
		k := len(arr)
		tr.DescendLessOrEqual(arr[len(arr)-100], func(item Int) bool {
			if item != arr[j] {
				b.Fatalf("mismatch: expected: %v, got %v", arr[j], item)
			}
			j--
			k--
			return true
		})
		if j != -1 {
			b.Fatalf("expected: %v, got %v", -1, j)
		}
		if k != 99 {
			b.Fatalf("expected: %v, got %v", 99, k)
		}
	}
}

const cloneTestSize = 10000

func cloneTestG[T Item[T]](t *testing.T, b *BTreeG[T], start int, p []T, wg *sync.WaitGroup, trees *[]*BTreeG[T], lock *syncutil.Mutex) {
	t.Logf("Starting new clone at %v", start)
	lock.Lock()
	*trees = append(*trees, b)
	lock.Unlock()
	for i := start; i < cloneTestSize; i++ {
		b.ReplaceOrInsert(p[i])
		if i%(cloneTestSize/5) == 0 {
			wg.Add(1)
			go cloneTestG(t, b.Clone(), i+1, p, wg, trees, lock)
		}
	}
	wg.Done()
}

func TestCloneConcurrentOperationsG(t *testing.T) {
	b := NewG[Int](*btreeDegree)
	trees := []*BTreeG[Int]{}
	p := perm(cloneTestSize)
	var wg sync.WaitGroup
	wg.Add(1)
	go cloneTestG(t, b, 0, p, &wg, &trees, &syncutil.Mutex{})
	wg.Wait()
	want := rang(cloneTestSize)
	t.Logf("Starting equality checks on %d trees", len(trees))
	for i, tree := range trees {
		if !reflect.DeepEqual(want, all(tree)) {
			t.Errorf("tree %v mismatch", i)
		}
	}
	t.Log("Removing half from first half")
	toRemove := rang(cloneTestSize)[cloneTestSize/2:]
	for i := range len(trees) / 2 {
		tree := trees[i]
		wg.Go(func() {
			for _, item := range toRemove {
				tree.Delete(item)
			}
		})
	}
	wg.Wait()
	t.Log("Checking all values again")
	for i, tree := range trees {
		var wantpart []Int
		if i < len(trees)/2 {
			wantpart = want[:cloneTestSize/2]
		} else {
			wantpart = want
		}
		if got := all(tree); !reflect.DeepEqual(wantpart, got) {
			t.Errorf("tree %v mismatch, want %v got %v", i, len(want), len(got))
		}
	}
}

func BenchmarkDeleteAndRestore(b *testing.B) {
	items := perm(16392)
	b.ResetTimer()
	b.Run(`CopyBigFreeList`, func(b *testing.B) {
		fl := NewFreeListG[Int](16392)
		tr := NewWithFreeListG[Int](*btreeDegree, fl)
		for _, v := range items {
			tr.ReplaceOrInsert(v)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dels := make([]Int, 0, tr.Len())
			tr.Ascend(ItemIteratorG[Int](func(b Int) bool {
				dels = append(dels, b)
				return true
			}))
			for _, del := range dels {
				tr.Delete(del)
			}
			// tr is now empty, we make a new empty copy of it.
			tr = NewWithFreeListG[Int](*btreeDegree, fl)
			for _, v := range items {
				tr.ReplaceOrInsert(v)
			}
		}
	})
	b.Run(`Copy`, func(b *testing.B) {
		tr := NewG[Int](*btreeDegree)
		for _, v := range items {
			tr.ReplaceOrInsert(v)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			dels := make([]Int, 0, tr.Len())
			tr.Ascend(ItemIteratorG[Int](func(b Int) bool {
				dels = append(dels, b)
				return true
			}))
			for _, del := range dels {
				tr.Delete(del)
			}
			// tr is now empty, we make a new empty copy of it.
			tr = NewG[Int](*btreeDegree)
			for _, v := range items {
				tr.ReplaceOrInsert(v)
			}
		}
	})
	b.Run(`ClearBigFreelist`, func(b *testing.B) {
		fl := NewFreeListG[Int](16392)
		tr := NewWithFreeListG[Int](*btreeDegree, fl)
		for _, v := range items {
			tr.ReplaceOrInsert(v)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			tr.Clear(true)
			for _, v := range items {
				tr.ReplaceOrInsert(v)
			}
		}
	})
	b.Run(`Clear`, func(b *testing.B) {
		tr := NewG[Int](*btreeDegree)
		for _, v := range items {
			tr.ReplaceOrInsert(v)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			tr.Clear(true)
			for _, v := range items {
				tr.ReplaceOrInsert(v)
			}
		}
	})
}
