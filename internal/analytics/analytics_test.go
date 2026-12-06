package analytics

import (
	"fmt"
	"math"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// ============================================================
// Хелперы
// ============================================================

func abs(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

// newTestAnalytics создаёт Analytics с окном windowSize.
// Используется во всех тестах для изоляции: каждый тест — свой экземпляр.
func newTestAnalytics(t *testing.T, windowSize int, threshold float64, warmup float64) *Analytics {
	t.Helper()
	return NewAnalytics(windowSize, threshold, 10000, warmup)
}

// waitForCount ждёт, пока в окне аналитики накопится нужное число событий.
// Возвращает false, если не дождались за timeout.
// Нужен потому, что MetricsCh асинхронен (канал + фоновая горутина processMetrics):
// после send в канал GetStats() ещё может вернуть устаревшие данные.
func waitForCount(a *Analytics, want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, _, count := a.GetStats()
		if count >= want {
			return true
		}
		time.Sleep(1 * time.Millisecond)
	}
	return false
}

// waitForAnomalies ждёт, пока счётчик anomalies станет >= want.
// Возвращает false, если не дождались за timeout.
// Нужен для детерминированной проверки детекции аномалий без хрупких time.Sleep.
func waitForAnomalies(a *Analytics, want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_, anomalies, _ := a.GetStats()
		if anomalies >= want {
			return true
		}
		time.Sleep(1 * time.Millisecond)
	}
	return false
}

// ============================================================
// Тест 1: точность rolling average > 70%
// ============================================================
//
// Task.txt: «проверьте предикты (точность > 70% на синтетических данных)».
//
// Идея: генерируем RPS ~ N(100, 5) (нормальный шум), после прогрева окна
// проверяем, что rolling average отклоняется от «истинного» среднего (100)
// не более чем на 10. Доля таких попаданий — accuracy.
func TestPredictionAccuracy(t *testing.T) {
	const (
		windowSize = 50
		warmup     = 0.5
		trueMean   = 100.0
		noise      = 5.0
		tolerance  = 10.0
		nSamples   = 200
	)

	a := newTestAnalytics(t, windowSize, 2.0, warmup)
	defer close(a.MetricsCh)

	// Прогрев: заполняем окно нормальными значениями.
	for i := 0; i < windowSize; i++ {
		rps := trueMean + rand.NormFloat64()*noise
		a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: rps}
	}
	if !waitForCount(a, windowSize, 2*time.Second) {
		t.Fatalf("window did not fill: want %d events", windowSize)
	}

	// Основная фаза: считаем accuracy по скользящему среднему.
	correct, total := 0, 0
	for i := 0; i < nSamples; i++ {
		rps := trueMean + rand.NormFloat64()*noise
		a.MetricsCh <- Metric{Timestamp: int64(windowSize + i), CPU: 50, RPS: rps}

		// Даём processMetrics обработать очередное событие.
		time.Sleep(500 * time.Microsecond)

		avg, _, _ := a.GetStats()
		if abs(avg-trueMean) < tolerance {
			correct++
		}
		total++
	}

	accuracy := float64(correct) / float64(total) * 100
	fmt.Printf("[TestPredictionAccuracy] accuracy = %.2f%% (correct %d/%d)\n",
		accuracy, correct, total)

	if accuracy < 70.0 {
		t.Errorf("accuracy too low: %.2f%% < 70%%", accuracy)
	}
}

// ============================================================
// Тест 2: детекция аномалий (z-score > 2σ)
// ============================================================
//
// Task.txt: «детекцию аномалий по отклонению (threshold > 2σ)».
//
// Идея: после прогрева окна нормальными значениями (~100) отправляем
// явную аномалию (RPS = 500, z-score >> 2) и ждём, что счётчик anomalies
// увеличится. Используем waitForAnomalies, а не time.Sleep — чтобы тест
// не падал ложно на медленной машине/CI.
func TestAnomalyDetection(t *testing.T) {
	const (
		windowSize = 50
		warmup     = 0.5
		trueMean   = 100.0
		noise      = 5.0
	)

	a := newTestAnalytics(t, windowSize, 2.0, warmup)
	defer close(a.MetricsCh)

	// Заполняем окно нормальными значениями.
	for i := 0; i < windowSize; i++ {
		rps := trueMean + rand.NormFloat64()*noise
		a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: rps}
	}
	if !waitForCount(a, windowSize, 2*time.Second) {
		t.Fatalf("window did not fill")
	}

	_, anomaliesBefore, _ := a.GetStats()

	// Отправляем аномалию: 500 при среднем 100 и σ≈5 → z-score ≈ 80.
	a.MetricsCh <- Metric{Timestamp: 9999, CPU: 99, RPS: 500}

	// Ждём, пока счётчик аномалий увеличится (детерминированно).
	if !waitForAnomalies(a, anomaliesBefore+1, 2*time.Second) {
		_, anomaliesAfter, _ := a.GetStats()
		t.Fatalf("anomaly not detected: before=%d, after=%d", anomaliesBefore, anomaliesAfter)
	}

	_, anomaliesAfter, _ := a.GetStats()
	fmt.Printf("[TestAnomalyDetection] anomalies before=%d, after=%d\n",
		anomaliesBefore, anomaliesAfter)
}

// ============================================================
// Тест 3: false positive rate < 10%
// ============================================================
//
// Task.txt: «детекцию (false positive < 10%)».
//
// Идея: после прогрева окна нормальными значениями отправляем ещё
// nNormal нормальных значений (без аномалий) и считаем, сколько раз
// счётчик anomalies ложно сработал. Делим на nNormal → FPR.
func TestFalsePositiveRate(t *testing.T) {
	const (
		windowSize = 50
		warmup     = 0.5
		trueMean   = 100.0
		noise      = 5.0
		nNormal    = 100
	)

	a := newTestAnalytics(t, windowSize, 2.0, warmup)
	defer close(a.MetricsCh)

	// Прогрев.
	for i := 0; i < windowSize; i++ {
		rps := trueMean + rand.NormFloat64()*noise
		a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: rps}
	}
	if !waitForCount(a, windowSize, 2*time.Second) {
		t.Fatalf("window did not fill")
	}

	_, anomaliesBefore, _ := a.GetStats()

	// Основная фаза: только нормальные значения, без аномалий.
	for i := 0; i < nNormal; i++ {
		rps := trueMean + rand.NormFloat64()*noise
		a.MetricsCh <- Metric{Timestamp: int64(windowSize + i), CPU: 50, RPS: rps}
		time.Sleep(500 * time.Microsecond)
	}

	// Ждём, пока все nNormal событий обработаются.
	// count = windowSize (50), он не растёт после заполнения.
	// Поэтому проверяем, что счётчик аномалий стабилизировался:
	// смотрим anomalies, ждём, пока не перестанет меняться в течение ~20ms.
	prev := -1
	for i := 0; i < 100; i++ {
		_, anomaliesAfter, _ := a.GetStats()
		if anomaliesAfter == prev {
			break
		}
		prev = anomaliesAfter
		time.Sleep(2 * time.Millisecond)
	}

	_, anomaliesAfter, _ := a.GetStats()
	falsePositives := anomaliesAfter - anomaliesBefore
	fpr := float64(falsePositives) / float64(nNormal) * 100

	fmt.Printf("[TestFalsePositiveRate] false positives=%d/%d, FPR=%.2f%%\n",
		falsePositives, nNormal, fpr)

	if fpr > 10.0 {
		t.Errorf("false positive rate too high: %.2f%% > 10%%", fpr)
	}
}

// ============================================================
// Тест 4: потокобезопасность GetStats (race detector)
// ============================================================
//
// Проверяем, что GetStats() можно вызывать параллельно с записью в канал
// без data race. Запускать с: go test -race ./internal/analytics/
func TestConcurrentGetStats(t *testing.T) {
	a := newTestAnalytics(t, 50, 2.0, 0.5)
	defer close(a.MetricsCh)

	// Заполняем окно.
	for i := 0; i < 50; i++ {
		a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: 100}
	}
	if !waitForCount(a, 50, 2*time.Second) {
		t.Fatalf("window did not fill")
	}

	var wg sync.WaitGroup

	// Писатель: шлёт метрики.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: float64(100 + i%10)}
		}
	}()

	// Читатели: дёргают GetStats().
	for j := 0; j < 4; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				avg, anomalies, count := a.GetStats()
				// Проверяем, что значения не «мусорные».
				if math.IsNaN(avg) || math.IsInf(avg, 0) {
					t.Errorf("avg is NaN/Inf: %v", avg)
				}
				if anomalies < 0 || count < 0 {
					t.Errorf("negative counter: anomalies=%d count=%d", anomalies, count)
				}
			}
		}()
	}

	// Важно: wg.Wait() гарантирует, что все sends сделаны ДО close(a.MetricsCh)
	// в defer — иначе возможен panic "send on closed channel".
	wg.Wait()
}

// ============================================================
// Тест 5: warmup — до заполнения warmupFraction аномалии не детектятся
// ============================================================
//
// Task.txt: warmupFraction = 0.5 → детекция после 25 событий (при окне 50).
// Проверяем: если отправить аномалию до warmup — счётчик anomalies не растёт.
func TestWarmupSuppressesAnomalies(t *testing.T) {
	const (
		windowSize = 50
		warmup     = 0.5 // детекция начинается после 25 событий
	)

	a := newTestAnalytics(t, windowSize, 2.0, warmup)
	defer close(a.MetricsCh)

	// Отправляем только 10 нормальных событий (< 25, warmup не пройден).
	for i := 0; i < 10; i++ {
		a.MetricsCh <- Metric{Timestamp: int64(i), CPU: 50, RPS: 100}
	}
	// Детерминированно ждём обработки 10 событий.
	if !waitForCount(a, 10, 2*time.Second) {
		t.Fatalf("failed to fill 10 events")
	}

	_, anomaliesBefore, countBefore := a.GetStats()

	// Отправляем явную аномалию.
	a.MetricsCh <- Metric{Timestamp: 999, CPU: 99, RPS: 10000}

	// Ждём, пока процесс обработает аномалию (count вырастет до 11).
	if !waitForCount(a, countBefore+1, 2*time.Second) {
		t.Fatalf("anomaly event was not processed")
	}

	_, anomaliesAfter, countAfter := a.GetStats()
	fmt.Printf("[TestWarmupSuppressesAnomalies] count=%d (warmup threshold=%d), anomalies=%d\n",
		countAfter, int(float64(windowSize)*warmup), anomaliesAfter)

	// До warmup детекция не должна срабатывать.
	if anomaliesAfter != anomaliesBefore {
		t.Errorf("anomaly detected before warmup: before=%d, after=%d (expected equal)",
			anomaliesBefore, anomaliesAfter)
	}
}
