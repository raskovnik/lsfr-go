package api

import (
	"log"
	"lsfrt/internal/api/handlers"
	"net/http"

	"github.com/go-chi/chi/v5"
)

func SetupRoutes(store *handlers.KV) http.Handler {
	r := chi.NewRouter()

	if err := store.LoadFromDisk(); err != nil {
		log.Fatal(err)
	}

	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "method not allowed", http.StatusBadRequest)
	})

	r.Route("/kv", func(r chi.Router) {
		// handle unsupported methods
		r.Put("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "key cannot be empty", http.StatusBadRequest)
		})
		r.Get("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "key cannot be empty", http.StatusBadRequest)
		})
		r.Delete("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "key cannot be empty", http.StatusBadRequest)
		})
		r.Post("/{key}", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})
		r.Patch("/{key}", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})

		r.Put("/{key}", store.PutKVHandler)
		r.Get("/{key}", store.GetKVHandler)
		r.Delete("/{key}", store.DeleteKVHandler)
	})
	r.Route("/clear", func(r chi.Router) {
		r.Put("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})
		r.Get("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})
		r.Patch("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})
		r.Post("/", func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		})
		r.Delete("/", store.ClearKVHandler)
	})
	return r
}
