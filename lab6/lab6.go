package main

import (
	"fmt"
	"io"
	"net/http"
	"sync"
)

// Data tructure to store the outcome of fetching a URL
type FetchResult struct {
	Url        string // The URL that was fetched
	StatusCode int    // HTTP status code
	Size       int    // Size of the response body in bytes
	Error      error  // Any error encountered during fetching
}

// WaitGroup to synchronize goroutines
var wg sync.WaitGroup

// Worker function
func worker(id int, jobs <-chan string, results chan<- FetchResult) {

	defer wg.Done() // calls Done() when the worker function returns

	for url := range jobs { // Each worker repeatedly receives URLs from the jobs channel:
		resp, err := http.Get(url) // Attempts to fetch the URL, storing the response and any error

		// Error during Get --- send error result
		if err != nil {
			results <- FetchResult{
				Url:        url,
				StatusCode: 0,
				Size:       0,
				Error:      err,
			}
			fmt.Printf("ERROR: %v\n", err)
			continue
		}

		// If get succeeds, read the page body
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()

		// Error reading body --- send error result with statuscode
		if err != nil {
			results <- FetchResult{
				Url:        url,
				StatusCode: resp.StatusCode,
				Size:       0,
				Error:      err,
			}
			fmt.Printf("ERROR: %v\n", err)
			continue
		}

		// Successful fetch --- send successful result
		results <- FetchResult{
			Url:        url,
			StatusCode: resp.StatusCode,
			Size:       len(body),
			Error:      nil,
		}
	}
}

func main() {
	// List of URLs to scrape
	urls := []string{
		"https://google.com/",
		"https://golang.org",
		"https://www.github.com",
		"https://uottawa.ca",
		"https://httpbin.org/get",
	}
	// Create channels for jobs and results
	numWorkers := 3
	jobs := make(chan string, len(urls))
	results := make(chan FetchResult, len(urls))

	// Tell WaitGroup how many goroutines to wait for
	wg.Add(numWorkers)

	// Start numWorkers worker goroutines
	for i := 0; i < numWorkers; i++ {
		go worker(i, jobs, results)
	}

	// Send jobs
	for _, url := range urls {
		jobs <- url
	}
	close(jobs)

	wg.Wait() // Wait for all workers to finish

	// Collect results
	for i := 0; i < len(urls); i++ {
		res := <-results
		fmt.Printf("%s → %d (%d bytes)\n", res.Url, res.StatusCode, res.Size)
	}

	fmt.Println("Scraping completed!")
}
