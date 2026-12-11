.PHONY: test up run answers break unbreak
test:    ; pytest -q
up:      ; docker compose up --build
run:     ; python -m pipeline run --all
answers: ; python -m pipeline answers --markdown
break:   ; python -m pipeline break --month 2024-03 --mode $${MODE:-bad_values}
unbreak: ; python -m pipeline unbreak --month 2024-03
