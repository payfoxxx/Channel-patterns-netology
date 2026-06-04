package main

import (
	"math/rand"
	"fmt"
	"time"
	"sync"
)

type Job struct {
	ID int
	URL string
}

type Result struct {
	Job Job
	Status int
	Duration time.Duration
}


func worker(jobs <-chan Job, results chan<-Result, wg *sync.WaitGroup) {
	defer wg.Done()

	for job := range jobs {
		duration := time.Duration(rand.Intn(500))*time.Millisecond // Гененрируем сколько будет длиться операция
		time.Sleep(duration) // Имитация действия

		// Имитация работы, чтобы выдать успешные и ошибочные ответы
		if rand.Intn(5) < 2 {
			results <-Result{ Job: job, Status: 400, Duration: duration }
		} else {
			results <-Result{ Job: job, Status: 200, Duration: duration }
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	
	// Список URL-адресов
	urls := []string{ 
			"https://www.weather.com/",
			"https://www.bank.ru/currencies/euro",
			"https://www.bmw.com/x3-models/1",
			"https://www.apple.com/13/1",
			"https://www.test.ru/getItem/15",
			"https://www.test.ru/getItem/11",
			"https://www.test.ru/getItem/17",
			"https://www.test.ru/getItem/12",
			"https://www.test.ru/getItem/16",
			"https://www.test.ru/getItem/17",
			"https://www.test.ru/getItem/21",
			"https://www.test.ru/getItem/122",
			"https://www.test.ru/getItem/23",
			"https://www.test.ru/getItem/24",
		}

	jobs := make(chan Job, 10) // Канал заданий, буферизируем чтобы сгладить нагрузку
	results := make(chan Result, len(urls)) 

	var wg sync.WaitGroup

	numWorkers := 5 // Кол-во воркеров
	for i := 1; i <= numWorkers; i++ {
		wg.Add(1)
		go worker(jobs, results, &wg)
	}

	for i, url := range urls {
		jobs <- Job{ ID: i, URL: url }
	}
	close(jobs)

	go func() {
		wg.Wait()
		close(results)
	}()

	var totalResults []Result // Слайс с результами
	var successCount int = 0 // Счетчик для успешных статус-кодов

	for res := range results {
		if res.Status == 200 {
			successCount++
		}
		fmt.Printf("Задание ID: %d URL: %s имеет код: %d время выполнения: %v\n", res.Job.ID, res.Job.URL, res.Status, res.Duration)
		totalResults = append(totalResults, res)
	}

	fmt.Printf("\nОбработано: %d заданий из них с успешным кодом: %d\n", len(totalResults), successCount)
}