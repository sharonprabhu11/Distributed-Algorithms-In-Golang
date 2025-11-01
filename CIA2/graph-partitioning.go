package main

import (
	"fmt"
	"math/rand"
	"math"
	"sort"
	"sync"
)

type Edge struct {
	U, V, W int
}

type Graph struct {
	Vertices int
	Edges    []Edge
}

const PRIME = 10000019 // a large prime > number of vertices

var (
    a1 = rand.Intn(PRIME-1) + 1
    a2 = rand.Intn(PRIME-1) + 1
    b  = rand.Intn(PRIME-1) + 1
)


// universal hash function for edge (u, v) -> here "seed" refers to the iteration so that each edge moves to a different bucket
func hashEdge(u, v, seed int) int {
    return ((a1*(u+seed) + a2*(v^seed) + b) % PRIME)
}// -> very important cause initially #iterations went to 800k T-T

type UnionFind struct {
	parent []int 
	rank   []int // tells the approximate tree height when 2 nodes are merging rank helps decide which will become the parent
}


func UF(n int) *UnionFind {
	parent := make([]int, n)
	rank := make([]int, n)
	for i := range parent {
		parent[i] = i //each element is its own parent
	}
	return &UnionFind{parent, rank}
}


func (uf *UnionFind) FindRoot(x int) int {
	if uf.parent[x] != x {
		uf.parent[x] = uf.FindRoot(uf.parent[x]) 
	}
	return uf.parent[x]
}


func (uf *UnionFind) Union(x, y int) {
	xr, yr := uf.FindRoot(x), uf.FindRoot(y) //checking for cycles
	if xr == yr {
		return
	}
	//merge the nodes the one with the smaller rank becomes the child
	if uf.rank[xr] < uf.rank[yr] {
		uf.parent[xr] = yr
	} else if uf.rank[xr] > uf.rank[yr] {
		uf.parent[yr] = xr
	} else {
		uf.parent[yr] = xr //if both are the same then we can just assign yr's parent as xr
		uf.rank[xr]++
	}
}

//Kruskal
func (g *Graph) KruskalMST() ([]Edge, int) {

	
	sort.Slice(g.Edges, func(i, j int) bool {
		return g.Edges[i].W < g.Edges[j].W
	})

	
	uf := UF(g.Vertices)
	var result []Edge 
	totalWeight := 0

	for _, e := range g.Edges {
		if uf.FindRoot(e.U) != uf.FindRoot(e.V) { 
			result = append(result, e)
			totalWeight += e.W
			uf.Union(e.U, e.V)
		}
	}
	return result, totalWeight
}

func (g *Graph) EdgePartition(memory int) ([]Edge, int) {
    edges := append([]Edge(nil), g.Edges...) //"..." -> varaiadic parameter, basically expands the slice into individual arguments instead of passig nums as a single argument
    iteration := 0

    for len(edges) > memory {
        iteration++
        l := int(math.Ceil(float64(len(edges)) / float64(memory)))//no. of partitions required

		//Adds the edges in a random way to the partitions
        partitions := make([][]Edge, l)
        for _, e := range edges {
            h := hashEdge(e.U, e.V, iteration)
            idx := h % l
            partitions[idx] = append(partitions[idx], e)
        }

        fmt.Printf("Iteration %d: %d partitions\n", iteration, l)

        
		// channel for collecting MST results
		partResults := make(chan []Edge, l)

        //partition’s MST is calculated in a goroutine
        var wg sync.WaitGroup // -> wait group lets you waits till multiple go routines finish
		
		wg.Add(l) // -> "im creating "l" go routines ( l = #partitions)
        for i := range partitions {
			
			//creating goroutines to calculate each partiotons MST
            go func(part []Edge) {
                defer wg.Done()// mark done when this goroutine finishes -> decrements
                if len(part) == 0 {
					partResults <- nil
                    return
                }

                pg := Graph{Vertices: g.Vertices, Edges: part}
                mstEdges, _ := pg.KruskalMST()

                partResults <- mstEdges // sending result using channel
            }(partitions[i])
        }

        //Wait for all goroutines to finish and close channel
		go func(){
			wg.Wait()
			close(partResults)
		}() // run wg.Wait() in a separate goroutine so main can keep reading from resultChan and avoid deadlock 
			
        // Merge all local results sequentially (no data race)
        var newEdges []Edge
        for partEdges := range partResults {
            newEdges = append(newEdges, partEdges...)
        }

        fmt.Printf("After iteration %d, edges reduced to %d\n", iteration, len(newEdges))
        edges = newEdges
    }

    // Final Kruskal on reduced edge set
    finalG := Graph{Vertices: g.Vertices, Edges: edges}
    return finalG.KruskalMST()
}


func main() {
	edges := []Edge{}
	edgeID := 1
	for i := range make([]int, 8){ 
		for j := range make([]int, 8)[i+1:] { //new syntax -> same as for j := i + 1; j < 8; j++ 
			edges = append(edges, Edge{U: i, V: j, W: edgeID})
			edgeID = edgeID + 2
		}
	}

	vertices := 8
	memorylimit := 10

	g := Graph{Vertices: vertices, Edges: edges}
	mst, weight := g.EdgePartition(memorylimit)

	fmt.Println("\nFinal MST:")
	for _, e := range mst {
		fmt.Printf("%d - %d: %d\n", e.U, e.V, e.W)
	}
	fmt.Println("Total weight:", weight)
}

//here scope for improvement -> you are calculating final MST in the main function, but in actual distributed machines one the workers will have to do it right, how would you implement 
//generator function to generation large graphs