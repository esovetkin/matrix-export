;;; matrix-export.el --- Search a local Matrix archive -*- lexical-binding: t; -*-

(require 'browse-url)
(require 'cl-lib)
(require 'hl-line)
(require 'json)
(require 'seq)
(require 'subr-x)
(require 'tabulated-list)
(require 'url-util)

(defgroup matrix-export nil
  "Browse a local Matrix archive."
  :group 'applications)

(defcustom matrix-export-program "matrix-export"
  "Path or executable name of the matrix-export CLI."
  :type 'file)

(defcustom matrix-export-config-file nil
  "Optional path to the Matrix export TOML configuration."
  :type '(choice (const :tag "Use CLI default" nil) file))

(defcustom matrix-export-output-directory nil
  "Optional archive directory that overrides the CLI configuration."
  :type '(choice (const :tag "Use CLI configuration" nil) directory))

(defcustom matrix-export-download-directory nil
  "Directory for attachments opened with `matrix-export-view-attachment'.
Nil uses the system Downloads directory with a matrix-export subdirectory."
  :type '(choice (const :tag "Use system Downloads" nil) directory))

(defcustom matrix-export-homeserver nil
  "Optional homeserver override used for sync and attachment downloads."
  :type '(choice (const :tag "Use saved session" nil) string))

(defcustom matrix-export-element-url "https://app.element.io"
  "Base URL of the Element Web instance used to open messages."
  :type 'string)

(defcustom matrix-export-read-state-file
  (expand-file-name "matrix-export-read.jsonl" user-emacs-directory)
  "File that records messages previewed locally in Emacs."
  :type 'file)

(defcustom matrix-export-fold-state-file
  (expand-file-name "matrix-export-folds.jsonl" user-emacs-directory)
  "File that records which threads are folded in Emacs."
  :type 'file)

(defface matrix-export-unread '((t :weight bold))
  "Face for unread messages and folded threads with unread messages.")

(defvar matrix-export-search-history nil)
(defvar matrix-export-viewer-history nil)
;; Each refresh owns a new view. Groups and results are stored newest-added
;; first for constant-time appends; the message index references the same rows.
(cl-defstruct matrix-export--view
  (query "") (threaded t) loading
  (groups (make-hash-table :test 'equal)) order
  (messages (make-hash-table :test 'equal))
  (count 0) read-state selected pending)

(cl-defstruct matrix-export--group
  id thread folded results before after bounds
  (rows (make-hash-table :test 'equal)) (unread 0))

;; (group, message) identifies an occurrence; promotion from context to a
;; result keeps that identity. The marker is only a derived rendering position.
(cl-defstruct matrix-export--row
  id group role data marker)

(defvar matrix-export--preferences (make-hash-table :test 'equal))
(defvar-local matrix-export--view nil)
(defvar-local matrix-export--preview-generation 0)
(defvar-local matrix-export--preview nil)
(defvar-local matrix-export--preview-window nil)
(defvar-local matrix-export--preview-id nil)
(defvar-local matrix-export--process nil)
(defvar-local matrix-export--sync-process nil)
(defvar-local matrix-export--sync-log nil)
(defvar-local matrix-export--sync-log-owner nil)
(defvar-local matrix-export--command nil)
(defvar-local matrix-export--status "")

(defun matrix-export--cli ()
  (let* ((candidate (expand-file-name matrix-export-program))
         (program (or (and (file-executable-p candidate)
                           (not (file-directory-p candidate))
                           candidate)
                      (executable-find matrix-export-program))))
    (unless program
      (user-error "Cannot find matrix-export. Set matrix-export-program"))
    (append (list program)
            (when matrix-export-config-file
              (list "--config" (expand-file-name matrix-export-config-file)))
            (when matrix-export-output-directory
              (list "--output" (expand-file-name matrix-export-output-directory))))))

(defun matrix-export--cancel ()
  (when (processp matrix-export--process)
    (let ((process matrix-export--process))
      (setq matrix-export--process nil)
      (when (process-live-p process)
        (delete-process process)))))

(defun matrix-export--request (arguments callback &optional on-batch on-error)
  (matrix-export--cancel)
  (let* ((target (current-buffer))
         (output (generate-new-buffer " *matrix-export output*"))
         (errors (generate-new-buffer " *matrix-export errors*"))
         (command (append matrix-export--command arguments))
         (remainder "")
         stream-error)
    (condition-case problem
        (setq matrix-export--process
              (make-process
               :name "matrix-export"
               :command command
               :buffer output
               :stderr errors
               :coding 'utf-8-unix
               :connection-type 'pipe
               :noquery t
               :filter
               (when on-batch
                 (lambda (process chunk)
                   (when (and (buffer-live-p target) (not stream-error))
                     (with-current-buffer target
                       (when (eq matrix-export--process process)
                         (condition-case problem
                             (save-match-data
                               (let ((text (concat remainder chunk))
                                     (start 0))
                                 (while (string-match "\n" text start)
                                   (let ((end (match-end 0)))
                                     (funcall on-batch
                                              (json-parse-string (substring text start (1- end))
                                                                 :object-type 'alist :array-type 'list
                                                                 :null-object nil))
                                     (setq start end)))
                                 (setq remainder (substring text start))))
                           (error (setq stream-error problem))))))))
               :sentinel
               (lambda (process _event)
                 (when (memq (process-status process) '(exit signal failed))
                   (unwind-protect
                       (when (buffer-live-p target)
                         (with-current-buffer target
                           (when (eq matrix-export--process process)
                             (setq matrix-export--process nil)
                             (condition-case problem
                                 (cond
                                  (stream-error (signal (car stream-error) (cdr stream-error)))
                                  ((not (zerop (process-exit-status process)))
                                   (let ((reason (with-current-buffer errors
                                                   (string-trim (buffer-string)))))
                                     (error "%s" (if (string-empty-p reason)
                                                      "matrix-export request failed"
                                                    reason))))
                                  (on-batch
                                   (unless (string-empty-p remainder)
                                     (error "Incomplete Matrix search results"))
                                   (funcall callback nil))
                                  (t
                                   (funcall callback
                                            (with-current-buffer output
                                              (goto-char (point-min))
                                              (json-parse-buffer :object-type 'alist
                                                                 :array-type 'list
                                                                 :null-object nil)))))
                               (error
                                (when on-error (funcall on-error))
                                (setq matrix-export--status " Request failed")
                                (message "%s" (error-message-string problem))))
                             (force-mode-line-update))))
                     (when (buffer-live-p output) (kill-buffer output))
                     (when (buffer-live-p errors) (kill-buffer errors)))))))
      (error
       (kill-buffer output)
       (kill-buffer errors)
       (when on-error
         (funcall on-error)
         (setq matrix-export--status " Request failed")
         (force-mode-line-update))
       (signal (car problem) (cdr problem))))))

(defun matrix-export--date (milliseconds)
  (if milliseconds
      (format-time-string "%Y-%m-%d %H:%M" (seconds-to-time (/ milliseconds 1000.0)))
    ""))

(defun matrix-export--load-local-state (file kind &optional previous)
  (let ((state (make-hash-table :test 'equal)))
    (condition-case problem
        (when (file-exists-p file)
          (with-temp-buffer
            (let ((coding-system-for-read 'utf-8-unix))
              (insert-file-contents file))
            (while (not (eobp))
              (let ((record (ignore-errors
                              (json-parse-string
                               (buffer-substring-no-properties (point) (line-end-position))
                               :array-type 'list :false-object :false))))
                (when (and (consp record) (stringp (car record)) (stringp (cadr record)))
                  (let ((id (cons (car record) (cadr record))))
                    (if (eq (nth 2 record) :false)
                        (remhash id state)
                      (puthash id t state)))))
              (forward-line 1))))
      (file-error
       (message "Matrix %s state could not be loaded (%s)" kind (error-message-string problem))
       (setq state (or previous (make-hash-table :test 'equal)))))
    state))

(defun matrix-export--append-local-state (file records kind)
  (let ((coding-system-for-write 'utf-8-unix))
    (condition-case problem
        (progn
          (make-directory (file-name-directory file) t)
          (let* ((size (file-attribute-size (file-attributes (file-truename file))))
                 (needs-newline
                  (and size (> size 0)
                       (with-temp-buffer
                         (insert-file-contents-literally file nil (1- size) size)
                         (not (eq (char-before (point-max)) ?\n))))))
            (with-file-modes #o600
              (write-region (concat (when needs-newline "\n")
                                    (mapconcat (lambda (record) (concat (json-serialize record) "\n"))
                                               records ""))
                            nil file 'append 'silent)))
          t)
      (file-error (message "Matrix %s state could not be saved (%s)"
                           kind (error-message-string problem))
                  nil))))

(defun matrix-export--clear-unread-face (start end)
  (let ((inhibit-read-only t))
    (while (< start end)
      (let ((face (get-text-property start 'face))
            (next (next-single-property-change start 'face nil end)))
        (cond
         ((eq face 'matrix-export-unread)
          (remove-text-properties start next '(face nil)))
         ((eq (car-safe face) 'matrix-export-unread)
          (put-text-property start next 'face (cdr face))))
        (setq start next)))))

(defun matrix-export--state-path (kind)
  (let ((file (expand-file-name (if (eq kind 'read)
                                   matrix-export-read-state-file
                                 matrix-export-fold-state-file)
                               user-emacs-directory)))
    (condition-case nil (file-truename file) (file-error file))))

(defun matrix-export--state (kind &optional reload)
  (let* ((file (matrix-export--state-path kind))
         (previous (gethash file matrix-export--preferences))
         (state (or (unless reload previous)
                    (matrix-export--load-local-state file kind previous)))
         changed)
    (when (and (eq kind 'read) previous (not (eq state previous)))
      (setq changed (make-hash-table :test 'equal))
      (maphash (lambda (id _) (unless (gethash id previous) (puthash id t changed))) state)
      (maphash (lambda (id _) (unless (gethash id state) (puthash id t changed))) previous)
      (when (zerop (hash-table-count changed))
        (setq state previous changed nil)))
    (puthash file state matrix-export--preferences)
    (when changed (matrix-export--notify-read file changed state previous))
    state))

(defun matrix-export--load-read-state (&optional reload)
  (let ((state (matrix-export--state 'read reload)))
    (when (and matrix-export--view
               (not (eq state (matrix-export--view-read-state matrix-export--view))))
      (matrix-export--rebase-read-state state))
    state))

(defun matrix-export--saved-folds (&optional reload)
  (matrix-export--state 'fold reload))

(defun matrix-export--save-fold (id folded)
  (let ((folds (matrix-export--saved-folds)))
    (when (matrix-export--append-local-state
           (matrix-export--state-path 'fold)
           (list (vector (car id) (cdr id) (or folded :false))) "fold")
      (if folded (puthash id t folds) (remhash id folds))
      t)))

(defun matrix-export--notify-read (file changed state previous)
  (unless (zerop (hash-table-count changed))
    (dolist (buffer (buffer-list))
      (with-current-buffer buffer
        (when (and matrix-export--view
                   (equal file (matrix-export--state-path 'read)))
          (save-restriction
            (widen)
            (if (eq previous (matrix-export--view-read-state matrix-export--view))
                (progn
                  (setf (matrix-export--view-read-state matrix-export--view) state)
                  (matrix-export--apply-read-rows changed state))
              (matrix-export--rebase-read-state state))))))))

(defun matrix-export--mark-read (ids)
  (let* ((file (matrix-export--state-path 'read))
         (messages (matrix-export--load-read-state))
         (changed (make-hash-table :test 'equal))
         records)
    (dolist (id ids)
      (unless (or (gethash id messages) (gethash id changed))
        (puthash id t changed)
        (push (vector (car id) (cdr id)) records)))
    (when (and records (matrix-export--append-local-state file (nreverse records) "read"))
      (maphash (lambda (id _) (puthash id t messages)) changed)
      (matrix-export--notify-read file changed messages messages))))

(defun matrix-export--data-id (data)
  (cons (alist-get 'room_id data) (alist-get 'event_id data)))

(defun matrix-export--data-thread (data)
  (when-let* ((thread (alist-get 'thread_info data)))
    (cons (alist-get 'room_id data) (alist-get 'root thread))))

(defun matrix-export--group (id &optional view)
  (gethash id (matrix-export--view-groups (or view matrix-export--view))))

(defun matrix-export--group-root (group)
  (gethash (matrix-export--group-id group) (matrix-export--group-rows group)))

(defun matrix-export--occurrence (row)
  (cons (matrix-export--row-group row) (matrix-export--row-id row)))

(defun matrix-export--lookup (key)
  (when-let* ((key)
              (group (matrix-export--group (car key))))
    (gethash (cdr key) (matrix-export--group-rows group))))

(defun matrix-export--row-at-point (&optional position)
  (matrix-export--lookup (tabulated-list-get-id position)))

(defun matrix-export--message-row-id (&optional position)
  (when-let* ((row (matrix-export--row-at-point position))
              ((matrix-export--archived-p row)))
    (matrix-export--row-id row)))

(defun matrix-export--reply-p (row)
  (and (eq (matrix-export--row-role row) 'result)
       (not (equal (matrix-export--row-id row) (matrix-export--row-group row)))))

(defun matrix-export--archived-p (row)
  (not (string-empty-p (or (alist-get 'from (matrix-export--row-data row)) ""))))

(defun matrix-export--message-unread-p (row messages)
  (and (matrix-export--archived-p row)
       (not (gethash (matrix-export--row-id row) messages))))

(defun matrix-export--row-unread-p (row messages)
  (or (matrix-export--message-unread-p row messages)
      (let ((group (matrix-export--group (matrix-export--row-group row))))
        (and (eq (matrix-export--row-role row) 'result)
             (equal (matrix-export--row-id row) (matrix-export--group-id group))
             (matrix-export--group-folded group)
             (> (matrix-export--group-unread group) 0)))))

(defun matrix-export--group-visible (group)
  (append (matrix-export--group-before group)
          (if (matrix-export--group-folded group)
              (let ((root (matrix-export--group-root group)))
                (when root (list root)))
            (reverse (matrix-export--group-results group)))
          (reverse (matrix-export--group-after group))))

(defun matrix-export--columns (row)
  (let* ((data (matrix-export--row-data row))
         (thread (alist-get 'thread_info data)))
    (vector (propertize (matrix-export--date (alist-get 'when data)) 'face 'shadow)
            (propertize (or (alist-get 'display_name data) (alist-get 'from data) "")
                        'face 'font-lock-variable-name-face)
            (propertize (alist-get 'room data) 'face 'font-lock-type-face)
            (concat (unless (eq (matrix-export--row-role row) 'result) "  [Context] ")
                    (when (eq (alist-get 'reply data) t) "  -> ")
                    (when thread (format "[%d/%d] " (alist-get 'position thread)
                                         (alist-get 'total thread)))
                    (alist-get 'thread data)))))

(defun matrix-export--entries ()
  (matrix-export--load-read-state)
  (cl-loop for group in (reverse (matrix-export--view-order matrix-export--view))
           append (mapcar (lambda (row) (list (matrix-export--occurrence row)
                                             (matrix-export--columns row)))
                          (matrix-export--group-visible group))))

(defun matrix-export--print-columns (key columns unread)
  (let ((start (point)))
    (tabulated-list-print-entry key columns)
    (when unread
      (let ((inhibit-read-only t))
        (add-face-text-property start (point) 'matrix-export-unread)))))

(defun matrix-export--locate-row (row position)
  (if (matrix-export--row-marker row)
      (set-marker (matrix-export--row-marker row) position)
    (setf (matrix-export--row-marker row) (copy-marker position t))))

(defun matrix-export--print-row (key columns)
  (let ((row (matrix-export--lookup key))
        (start (point)))
    (matrix-export--print-columns key columns
                                  (matrix-export--row-unread-p row (matrix-export--view-read-state matrix-export--view)))
    (matrix-export--locate-row row start)))

(defun matrix-export--render-rows (rows messages)
  "Insert ROWS as one block, then index their visible positions."
  (when rows
    (let* ((format tabulated-list-format)
           (padding tabulated-list-padding)
           (entries (mapcar (lambda (row)
                              (list (matrix-export--occurrence row)
                                    (matrix-export--columns row)
                                    (matrix-export--row-unread-p row messages)))
                            rows))
           (start (point))
           offsets
           (text (with-temp-buffer
                   (setq tabulated-list-format format tabulated-list-padding padding)
                   (dolist (entry entries)
                     (push (1- (point)) offsets)
                     (apply #'matrix-export--print-columns entry))
                   (buffer-string))))
      (let ((inhibit-read-only t))
        (insert text))
      (cl-mapc (lambda (row offset)
                 (matrix-export--locate-row row (+ start offset)))
               rows (nreverse offsets)))))

(defun matrix-export--position (row)
  (when (and row (matrix-export--row-marker row))
    (marker-position (matrix-export--row-marker row))))

(defun matrix-export--row-end (row)
  (save-excursion
    (goto-char (matrix-export--position row))
    (line-beginning-position 2)))

(defun matrix-export--erase-row (row)
  (when-let* ((start (matrix-export--position row)))
    (let ((inhibit-read-only t))
      (delete-region start (matrix-export--row-end row))
      (set-marker (matrix-export--row-marker row) nil))))

(defun matrix-export--refresh-unread-row (row messages)
  (when-let* ((start (matrix-export--position row)))
    (let ((end (matrix-export--row-end row))
          (inhibit-read-only t))
      (matrix-export--clear-unread-face start end)
      (when (matrix-export--row-unread-p row messages)
        (add-face-text-property start end 'matrix-export-unread)))))

(defun matrix-export--refresh-root (group messages)
  (when-let* ((root (matrix-export--group-root group)))
    (matrix-export--refresh-unread-row root messages)))

(defun matrix-export--rebase-read-state (messages)
  "Recompute derived styling when a view changes its preference map."
  (setf (matrix-export--view-read-state matrix-export--view) messages)
  (dolist (group (matrix-export--view-order matrix-export--view))
    (setf (matrix-export--group-unread group)
          (cl-count-if (lambda (row)
                         (and (matrix-export--reply-p row)
                              (matrix-export--message-unread-p row messages)))
                       (matrix-export--group-results group)))
    (maphash (lambda (_ row) (matrix-export--refresh-unread-row row messages))
             (matrix-export--group-rows group)))
  (set-buffer-modified-p nil))

(defun matrix-export--apply-read-rows (ids messages)
  (let ((groups (make-hash-table :test 'eq)))
    (maphash
     (lambda (id _)
       (dolist (row (gethash id (matrix-export--view-messages matrix-export--view)))
         (let ((group (matrix-export--group (matrix-export--row-group row))))
           (when (and (matrix-export--reply-p row) (matrix-export--archived-p row))
             (cl-incf (matrix-export--group-unread group) (if (gethash id messages) -1 1))
             (puthash group t groups))
           (matrix-export--refresh-unread-row row messages))))
     ids)
    (maphash
     (lambda (group _)
       (matrix-export--refresh-root group messages))
     groups))
  (set-buffer-modified-p nil))

(defun matrix-export--add-row (group data role)
  (let* ((id (matrix-export--data-id data))
         (row (make-matrix-export--row :id id :group (matrix-export--group-id group)
                                       :role role :data data)))
    (puthash id row (matrix-export--group-rows group))
    (push row (gethash id (matrix-export--view-messages matrix-export--view)))
    row))

(defun matrix-export--merge-result (data folds messages)
  "Merge DATA into the view; return the row and its previous role, if any."
  (let* ((id (matrix-export--data-id data))
         (thread (matrix-export--data-thread data))
         (key (or thread id))
         (group (or (matrix-export--group key)
                    (let ((new (make-matrix-export--group :id key :thread thread
                                                         :folded (and thread (gethash key folds)))))
                      (puthash key new (matrix-export--view-groups matrix-export--view))
                      (push new (matrix-export--view-order matrix-export--view))
                      new)))
         (row (gethash id (matrix-export--group-rows group)))
         (previous (and row (matrix-export--row-role row))))
    (unless (eq previous 'result)
      (if row
          (progn
            (if (eq previous 'before)
                (setf (matrix-export--group-before group) (delq row (matrix-export--group-before group)))
              (setf (matrix-export--group-after group) (delq row (matrix-export--group-after group))))
            (setf (matrix-export--row-role row) 'result
                  (matrix-export--row-data row) data))
        (setq row (matrix-export--add-row group data 'result)))
      (push row (matrix-export--group-results group))
      (cl-incf (matrix-export--view-count matrix-export--view))
      (when (and (matrix-export--reply-p row) (matrix-export--message-unread-p row messages))
        (cl-incf (matrix-export--group-unread group)))
      (cons row previous))))

(defun matrix-export--result-position (group)
  (let ((prior (cadr (matrix-export--group-results group))))
    (cond
     ((matrix-export--position prior) (matrix-export--row-end prior))
     ((matrix-export--group-before group)
      (matrix-export--row-end (car (last (matrix-export--group-before group)))))
     (t (point-max)))))

(defun matrix-export--select-visible (key)
  (when-let* ((row (matrix-export--lookup key))
              (visible (if (matrix-export--position row)
                           row
                         (matrix-export--group-root (matrix-export--group (matrix-export--row-group row)))))
              (position (matrix-export--position visible)))
    (unless (equal (tabulated-list-get-id) (matrix-export--occurrence visible))
      (goto-char position))
    (setf (matrix-export--view-selected matrix-export--view) (matrix-export--occurrence visible))
    t))

(defun matrix-export--capture-selection ()
  (let ((key (tabulated-list-get-id)))
    (unless (equal key (matrix-export--view-selected matrix-export--view))
      (setf (matrix-export--view-pending matrix-export--view) nil
            (matrix-export--view-selected matrix-export--view) key))))

(defun matrix-export--restore-pending ()
  (when-let* ((pending (matrix-export--view-pending matrix-export--view))
              (row (or (matrix-export--lookup pending)
                       (seq-find (lambda (row) (eq (matrix-export--row-role row) 'result))
                                 (gethash (cdr pending) (matrix-export--view-messages matrix-export--view)))))
              ((matrix-export--select-visible (matrix-export--occurrence row))))
    (setf (matrix-export--view-pending matrix-export--view) nil)
    t))

(defun matrix-export--append-search-rows (rows)
  (matrix-export--capture-selection)
  (let ((selected (matrix-export--view-selected matrix-export--view))
        (folds (matrix-export--saved-folds))
        (messages (matrix-export--load-read-state))
        (dirty (make-hash-table :test 'eq))
        (windows (matrix-export--window-anchors))
        appended insertion)
    (save-excursion
      (cl-labels ((flush ()
                    (when appended
                      (goto-char insertion)
                      (matrix-export--render-rows (nreverse appended) messages)
                      (setq appended nil insertion nil))))
        (dolist (data rows)
          (when-let* ((change (matrix-export--merge-result data folds messages)))
            (let* ((row (car change))
                   (previous (cdr change))
                   (group (matrix-export--group (matrix-export--row-group row)))
                   (prior (cadr (matrix-export--group-results group)))
                   (hidden (and (matrix-export--group-folded group) (matrix-export--reply-p row))))
              (when previous
                (flush)
                (matrix-export--erase-row row))
              (unless hidden
                (when (and appended
                           (not (or (eq prior (car appended))
                                    (and (not prior) (= insertion (point-max))))))
                  (flush))
                (unless appended (setq insertion (matrix-export--result-position group)))
                (push row appended))
              (when hidden (puthash group t dirty)))))
        (flush))
      (maphash (lambda (group _) (matrix-export--refresh-root group messages)) dirty))
    (let ((restored (matrix-export--restore-pending)))
      (unless (or restored (matrix-export--select-visible selected))
        (goto-char (point-min))
        (setf (matrix-export--view-selected matrix-export--view) (tabulated-list-get-id)))
      (unless restored (matrix-export--restore-window-anchors windows))
      (matrix-export--refresh-selection restored)))
  (set-buffer-modified-p nil))

(defun matrix-export--window-anchors ()
  (mapcar (lambda (window)
            (cons window (tabulated-list-get-id (window-start window))))
          (get-buffer-window-list (current-buffer) nil t)))

(defun matrix-export--restore-window-anchors (anchors)
  (dolist (window anchors)
    (when-let* ((position (matrix-export--position (matrix-export--lookup (cdr window))))
                ((/= position (window-start (car window)))))
      (set-window-start (car window) position t))))

(defun matrix-export--rerender-group (group old-visible selected)
  (let ((start (matrix-export--position (car old-visible)))
        (inhibit-read-only t))
    (when start
      (let ((windows (matrix-export--window-anchors)))
        (delete-region start (matrix-export--row-end (car (last old-visible))))
        (dolist (row old-visible) (set-marker (matrix-export--row-marker row) nil))
        (goto-char start)
        (let ((messages (matrix-export--load-read-state)))
          (matrix-export--render-rows (matrix-export--group-visible group) messages))
        (matrix-export--select-visible selected)
        (matrix-export--restore-window-anchors windows))))
  (set-buffer-modified-p nil)
  (matrix-export--refresh-selection))

(defun matrix-export--selected-row ()
  (matrix-export--lookup (matrix-export--view-selected matrix-export--view)))

(defun matrix-export--choose-row ()
  (setf (matrix-export--view-pending matrix-export--view) nil
        (matrix-export--view-selected matrix-export--view) (tabulated-list-get-id))
  (matrix-export--selected-row))

(defun matrix-export-toggle-thread ()
  "Fold or unfold the thread at point."
  (interactive)
  (when-let* ((row (matrix-export--choose-row))
              ((eq (matrix-export--row-role row) 'result))
              (group (matrix-export--group (matrix-export--row-group row)))
              ((matrix-export--group-thread group))
              ((matrix-export--view-threaded matrix-export--view)))
    (let ((folded (not (matrix-export--group-folded group)))
          (visible (matrix-export--group-visible group)))
      (when (matrix-export--save-fold (matrix-export--group-id group) folded)
        (setf (matrix-export--group-folded group) folded)
        (matrix-export--rerender-group group visible
                                       (cons (matrix-export--group-id group)
                                             (matrix-export--group-id group)))))))

(defun matrix-export-mark-read ()
  "Mark the current message, folded thread, or selected messages as read locally."
  (interactive)
  (let (ids)
    (if (use-region-p)
        (let ((start (region-beginning)) (end (region-end)))
          (if (and (= start (point-min)) (= end (point-max)))
              (maphash (lambda (id _) (push id ids)) (matrix-export--view-messages matrix-export--view))
            (save-excursion
              (goto-char start)
              (while (< (point) end)
                (when-let* ((id (matrix-export--message-row-id))) (push id ids))
                (forward-line 1))))
          (deactivate-mark))
      (when-let* ((row (matrix-export--choose-row))
                  (group (matrix-export--group (matrix-export--row-group row))))
        (setq ids (if (and (eq (matrix-export--row-role row) 'result)
                           (matrix-export--group-folded group))
                      (mapcar #'matrix-export--row-id (matrix-export--group-results group))
                    (list (matrix-export--row-id row))))))
    (when ids
      (matrix-export--mark-read
       (seq-filter (lambda (id)
                     (seq-some #'matrix-export--archived-p
                               (gethash id (matrix-export--view-messages matrix-export--view))))
                   ids)))
    (matrix-export--refresh-selection)))

(defun matrix-export--merge-context (group older newer)
  (let (added)
    (dolist (item (list (cons older 'after) (cons newer 'before)))
      (when (and (car item)
                 (not (gethash (matrix-export--data-id (car item)) (matrix-export--group-rows group))))
        (let ((row (matrix-export--add-row group (car item) (cdr item))))
          (if (eq (cdr item) 'before)
              (push row (matrix-export--group-before group))
            (push row (matrix-export--group-after group)))
          (setq added t))))
    added))

(defun matrix-export--insert-room-context (key older newer)
  (let* ((group (matrix-export--group key))
         (visible (matrix-export--group-visible group))
         (selected (tabulated-list-get-id)))
    (when (matrix-export--merge-context group older newer)
      (matrix-export--rerender-group group visible selected)
      t)))

(defun matrix-export-expand-room-context ()
  "Add the next older and newer messages from the selected message's room."
  (interactive)
  (let* ((row (or (matrix-export--choose-row)
                  (user-error "Select an archived message to expand its room context")))
         (id (or (matrix-export--message-row-id)
                 (user-error "Select an archived message to expand its room context")))
         (group (matrix-export--group (matrix-export--row-group row)))
         (view matrix-export--view)
         (bounds (matrix-export--group-bounds group))
         (older-from (or (car bounds) (cdr id)))
         (newer-from (or (cdr bounds) (cdr id)))
         (command matrix-export--command)
         (context
          (with-temp-buffer
            (let ((status (apply #'process-file (car command) nil '(t t) nil
                                 (append (cdr command)
                                         (list "context" (concat "--room=" (car id))
                                               (concat "--event=" (cdr id))
                                               (concat "--older-from=" older-from)
                                               (concat "--newer-from=" newer-from))))))
              (unless (eq status 0)
                (user-error "%s" (string-trim (buffer-string))))
              (goto-char (point-min))
              (json-parse-buffer :object-type 'alist :null-object nil)))))
    (when (eq view matrix-export--view)
      (let ((older (alist-get 'older context))
            (newer (alist-get 'newer context)))
        (setf (matrix-export--group-bounds group)
              (cons (or (alist-get 'event_id older) older-from)
                    (or (alist-get 'event_id newer) newer-from)))
        (unless (matrix-export--insert-room-context (matrix-export--group-id group) older newer)
          (message (if (or older newer) "Adjacent room messages are already in this group"
                     "No more messages in this room")))))))

(defun matrix-export--result-status ()
  (let ((count (matrix-export--view-count matrix-export--view)))
    (setq matrix-export--status
          (format " %s%d %s%s" (if (matrix-export--view-threaded matrix-export--view) "Threaded · " "")
                  count (if (= count 1) "result" "results")
                  (if (matrix-export--view-loading matrix-export--view) " · Loading…" ""))))
  (force-mode-line-update))

(defun matrix-export--clear-results (&optional pending loading)
  (let ((old matrix-export--view))
    (dolist (group (matrix-export--view-order old))
      (maphash (lambda (_ row)
                 (when (matrix-export--row-marker row)
                   (set-marker (matrix-export--row-marker row) nil)))
               (matrix-export--group-rows group)))
    (setq matrix-export--view
          (make-matrix-export--view :query (matrix-export--view-query old)
                                    :threaded (matrix-export--view-threaded old)
                                    :pending pending :loading loading)))
  (let ((inhibit-read-only t)) (erase-buffer))
  (when (buffer-live-p matrix-export--preview)
    (with-current-buffer matrix-export--preview
      (cl-incf matrix-export--preview-generation)
      (matrix-export--cancel)))
  (set-buffer-modified-p nil)
  (matrix-export--refresh-selection))

(defun matrix-export-refresh ()
  "Reload the current Matrix search and saved read and fold state."
  (interactive)
  (matrix-export--capture-selection)
  (let ((pending (or (matrix-export--view-pending matrix-export--view)
                     (matrix-export--view-selected matrix-export--view))))
    (matrix-export--load-read-state t)
    (matrix-export--saved-folds t)
    (matrix-export--clear-results pending t))
  (setq matrix-export--status " Searching…")
  (force-mode-line-update)
  (let ((view matrix-export--view))
    (matrix-export--request
     (append (list "search" "--stream" (concat "--query=" (matrix-export--view-query view)))
             (when (matrix-export--view-threaded view) (list "--threads")))
     (lambda (_)
       (when (eq view matrix-export--view)
         (matrix-export--capture-selection)
         (let ((pending (matrix-export--view-pending view)))
           (setf (matrix-export--view-loading view) nil
                 (matrix-export--view-pending view) nil)
           (matrix-export--refresh-selection pending))
         (matrix-export--result-status)))
     (lambda (rows)
       (when (eq view matrix-export--view)
         (let ((first (zerop (matrix-export--view-count view))))
           (matrix-export--append-search-rows rows)
           (matrix-export--result-status)
           (when (and first (get-buffer-window (current-buffer))) (redisplay)))))
     (lambda () (when (eq view matrix-export--view) (matrix-export--clear-results))))))

(defun matrix-export-toggle-threads ()
  "Toggle grouping by thread and sorting by latest activity."
  (interactive)
  (let ((view matrix-export--view))
    (setf (matrix-export--view-threaded view) (not (matrix-export--view-threaded view))))
  (matrix-export-refresh))

(defun matrix-export--search-query (query)
  (unless (equal query (matrix-export--view-query matrix-export--view))
    (matrix-export--cancel)
    (setf (matrix-export--view-query matrix-export--view) query)
    (matrix-export--clear-results)
    (deactivate-mark))
  (matrix-export-refresh))

(defconst matrix-export--search-filters '("from:" "room:" "attachment:" "date:"))
(defconst matrix-export--search-operators '("AND" "OR" "NOT" "XOR" "NEAR" "ADJ"))

(defun matrix-export--complete-search-keyword ()
  (let* ((prompt-end (minibuffer-prompt-end))
         (end (point))
         (start (save-excursion (skip-chars-backward "A-Za-z" prompt-end) (point))))
    (when (and (or (= start prompt-end)
                   (save-excursion
                     (goto-char (1- start))
                     (looking-at-p "[[:space:]()]")))
               (not (looking-at-p "[^[:space:]()]")))
      (let ((depth 0)
            (case-fold-search t)
            in-quote)
        (save-excursion
          (goto-char prompt-end)
          (while (and (not in-quote)
                      (re-search-forward
                       (concat "\\_<" (regexp-opt matrix-export--search-filters t)
                               "\"\\|[\"“”()]")
                       start t))
            (pcase (char-before)
              (?\( (cl-incf depth))
              (?\) (cl-decf depth))
              (_ (setq in-quote
                       (not (re-search-forward
                             (if (match-beginning 1) "\\=\\(?:[^\"\\\\]\\|\\\\.\\)*\"" "[\"“”]")
                             start t)))))))
        (unless in-quote
          (list start end
                (if (zerop depth)
                    (append matrix-export--search-filters matrix-export--search-operators)
                  matrix-export--search-operators)
                :exclusive 'no))))))

(defun matrix-export--setup-search-minibuffer ()
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "TAB") #'completion-at-point)
    (define-key map (kbd "<tab>") #'completion-at-point)
    (use-local-map (make-composed-keymap map (current-local-map))))
  (setq-local completion-ignore-case t)
  (add-hook 'completion-at-point-functions #'matrix-export--complete-search-keyword nil t))

(defun matrix-export-search ()
  "Search text with optional from:, date:, room:, and attachment: filters.
Press TAB in the prompt to complete a query keyword.
An empty query shows all messages."
  (interactive)
  (matrix-export--search-query
   (string-trim
    (minibuffer-with-setup-hook #'matrix-export--setup-search-minibuffer
      (read-string "Matrix search: " nil 'matrix-export-search-history)))))

(defun matrix-export-show-room ()
  "Show all archived messages from the selected message's room."
  (interactive)
  (let ((id (when-let* ((row (matrix-export--choose-row))
                        ((matrix-export--archived-p row)))
              (matrix-export--row-id row))))
    (unless id (user-error "Select an archived message to show its room"))
    (setf (matrix-export--view-threaded matrix-export--view) t)
    (matrix-export--search-query (concat "room:" (json-serialize (car id))))))

(defun matrix-export--quit-search ()
  "Close the preview or return to all messages from a filtered search."
  (interactive)
  (cond
   ((and (buffer-live-p matrix-export--preview)
         (with-current-buffer matrix-export--preview
           (matrix-export--message-pane)))
    (matrix-export--kill-preview))
   ((not (string-empty-p (matrix-export--view-query matrix-export--view)))
    (matrix-export--search-query ""))))

(defun matrix-export--quit ()
  (interactive)
  (when (kill-buffer (current-buffer))
    (set-buffer (window-buffer (selected-window)))))

(defun matrix-export--message-pane ()
  (when (and (window-live-p matrix-export--preview-window)
             (eq (window-buffer matrix-export--preview-window) (current-buffer)))
    matrix-export--preview-window))

(defun matrix-export--delete-message-pane ()
  (when-let* ((pane (matrix-export--message-pane)))
    (when (eq (window-deletable-p pane) t)
      (delete-window pane))))

(defun matrix-export--kill-preview ()
  (when (buffer-live-p matrix-export--preview)
    (kill-buffer matrix-export--preview)))

(defun matrix-export--message-sender (detail)
  (when-let* ((sender (alist-get 'from detail)))
    (if-let* ((name (alist-get 'display_name detail)))
        (format "%s (%s)" name sender)
      sender)))

(defun matrix-export--insert-message-link (label url)
  (insert-text-button label 'follow-link t
                      'action (lambda (_) (browse-url url))))

(defun matrix-export--show-message (detail)
  (let ((inhibit-read-only t)
        (url (alist-get 'url detail)))
    (erase-buffer)
    (insert (propertize "Room: " 'face 'bold) (alist-get 'room detail) "\n")
    (when-let* ((sender (matrix-export--message-sender detail)))
      (insert (propertize "From: " 'face 'bold) sender "\n"))
    (when-let* ((date (alist-get 'when detail)))
      (insert (propertize "When: " 'face 'bold) (matrix-export--date date) "\n"))
    (insert (propertize "URL:  " 'face 'bold))
    (matrix-export--insert-message-link url url)
    (insert "\n\n")
    (when-let* ((original (alist-get 'in_reply_to detail)))
      (insert (propertize "In reply to: " 'face 'bold))
      (matrix-export--insert-message-link
       (or (matrix-export--message-sender original) "Referenced message")
       (alist-get 'url original))
      (insert "\n" (replace-regexp-in-string "^" "│ " (alist-get 'body original)) "\n\n"))
    (insert (alist-get 'body detail))
    (goto-char (point-min))
    (when-let* ((pane (matrix-export--message-pane)))
      (set-window-point pane (point-min))
      (set-window-start pane (point-min))
      (when (and (numberp (alist-get 'when detail))
                 (buffer-live-p matrix-export--sync-log-owner))
        (let ((id matrix-export--preview-id))
          (with-current-buffer matrix-export--sync-log-owner
            (matrix-export--mark-read (list id))))))
    (setq matrix-export--status "")))

(defun matrix-export--load-preview (id)
  (setq matrix-export--preview-id id
        matrix-export--status (if id " Loading…" ""))
  (let ((inhibit-read-only t))
    (erase-buffer))
  (let ((generation (cl-incf matrix-export--preview-generation)))
    (if id
        (matrix-export--request
         (list "message" (concat "--room=" (car id)) (concat "--event=" (cdr id)))
         (lambda (detail)
           (when (= generation matrix-export--preview-generation)
             (matrix-export--show-message detail))))
      (matrix-export--cancel)))
  (force-mode-line-update))

(defun matrix-export--follow-selection (&optional reload-preview)
  (matrix-export--capture-selection)
  (unless (matrix-export--view-pending matrix-export--view)
    (when (buffer-live-p matrix-export--preview)
      (let ((id (when-let* ((row (matrix-export--selected-row))) (matrix-export--row-id row))))
        (with-current-buffer matrix-export--preview
          (when (and (matrix-export--message-pane)
                     (or (and reload-preview id)
                         (not (equal id matrix-export--preview-id))))
            (matrix-export--load-preview id)))))))

(defun matrix-export--refresh-selection (&optional reload-preview)
  (hl-line-highlight)
  (matrix-export--follow-selection reload-preview))

(defun matrix-export--row-range ()
  (when (matrix-export--row-at-point)
    (cons (line-beginning-position) (line-beginning-position 2))))

(defun matrix-export--post-command ()
  (when (and (matrix-export--view-pending matrix-export--view)
             (eq this-command 'mouse-set-point))
    (matrix-export--choose-row))
  (matrix-export--follow-selection))

(defun matrix-export--track-selection ()
  (setq-local hl-line-sticky-flag t
              tabulated-list-entries #'matrix-export--entries
              tabulated-list-printer #'matrix-export--print-row
              hl-line-range-function #'matrix-export--row-range
              mode-line-process '(:eval (concat matrix-export--status
                                                (when matrix-export--sync-process " · Syncing…"))))
  (hl-line-mode 1)
  (add-hook 'post-command-hook #'matrix-export--post-command nil t))

(defun matrix-export-open-message ()
  "Preview the selected message or thread root below the list."
  (interactive)
  (let* ((id (when-let* ((row (matrix-export--choose-row))) (matrix-export--row-id row)))
         (owner (current-buffer))
         (directory default-directory)
         (command matrix-export--command)
         (settings (mapcar (lambda (variable) (cons variable (symbol-value variable)))
                           '(matrix-export-download-directory matrix-export-homeserver
                             matrix-export-element-url)))
         (pane (when (buffer-live-p matrix-export--preview)
                 (with-current-buffer matrix-export--preview
                   (matrix-export--message-pane)))))
    (unless id (user-error "No message on this line"))
    (unless (and pane (eq (window-frame pane) (selected-frame)))
      (let ((new-pane (split-window (selected-window) nil 'below)))
        (when pane
          (with-current-buffer matrix-export--preview
            (matrix-export--delete-message-pane)))
        (setq pane new-pane)))
    (unless (buffer-live-p matrix-export--preview)
      (setq matrix-export--preview (generate-new-buffer "*Matrix message*"))
      (with-current-buffer matrix-export--preview
        (matrix-export-message-mode)))
    (set-window-buffer pane matrix-export--preview)
    (with-current-buffer matrix-export--preview
      (setq default-directory directory
            matrix-export--preview-window pane
            matrix-export--sync-log-owner owner
            matrix-export--command command)
      (dolist (setting settings)
        (set (make-local-variable (car setting)) (cdr setting)))
      (matrix-export--load-preview id))))

(defun matrix-export--selected-message ()
  (if (derived-mode-p 'matrix-export-message-mode)
      (let ((id matrix-export--preview-id)
            (owner matrix-export--sync-log-owner))
        (if (buffer-live-p owner)
            (with-current-buffer owner
              (unless (matrix-export--view-pending matrix-export--view)
                (when (equal id (when-let* ((row (matrix-export--selected-row)))
                                  (matrix-export--row-id row))) id)))
          id))
    (when-let* ((row (matrix-export--choose-row)))
      (matrix-export--refresh-selection)
      (matrix-export--row-id row))))

(defun matrix-export-open-in-element ()
  "Open the selected or previewed message in Element Web."
  (interactive)
  (let ((id (matrix-export--selected-message)))
    (unless (consp id)
      (user-error "No message selected"))
    (browse-url
     (concat (string-trim-right matrix-export-element-url "/+")
             "/#/room/" (url-hexify-string (car id))
             "/" (url-hexify-string (cdr id))))))

(defun matrix-export-view-attachment ()
  "Download the selected or previewed message's attachment and open it."
  (interactive)
  (let ((id (matrix-export--selected-message)))
    (unless (consp id)
      (user-error "No message selected"))
    (let* ((default (or (executable-find "xdg-open")
                        (and (eq system-type 'darwin) (executable-find "open"))
                        (executable-find "emacs")))
           (prompt (if default
                       (format "Open attachment with (default %s): " (file-name-nondirectory default))
                     "Open attachment with: "))
           (input (read-shell-command prompt nil 'matrix-export-viewer-history
                                      (and default (shell-quote-argument default))))
           (viewer (if (string-empty-p (string-trim input))
                       (when default (list default))
                     (split-string-shell-command input)))
           (program (and (car viewer) (executable-find (car viewer)))))
      (unless program
        (user-error "Viewer executable not found"))
      (let ((arguments (append matrix-export--command
                               (list "attachment" (concat "--room=" (car id))
                                     (concat "--event=" (cdr id)))
                               (when matrix-export-download-directory
                                 (list "--directory"
                                       (expand-file-name matrix-export-download-directory)))
                               (when matrix-export-homeserver
                                 (list "--homeserver" matrix-export-homeserver))))
            (output (generate-new-buffer " *matrix-export attachment*")))
        (condition-case problem
            (make-process
             :name "matrix-export attachment" :command arguments :buffer output
             :coding 'utf-8-unix :connection-type 'pipe :noquery t
             :sentinel
             (lambda (process _event)
               (when (memq (process-status process) '(exit signal failed))
                 (unwind-protect
                     (condition-case problem
                         (with-current-buffer output
                           (unless (and (eq (process-status process) 'exit)
                                        (zerop (process-exit-status process)))
                             (error "%s" (string-trim (buffer-string))))
                           (goto-char (point-min))
                           (let ((path (json-parse-buffer)))
                             (unless (and (stringp path) (file-name-absolute-p path)
                                          (file-regular-p path))
                               (error "Invalid attachment download path"))
                             (make-process
                              :name "matrix-export viewer" :noquery t
                              :command (cons program (append (cdr viewer) (list path)))
                              :sentinel
                              (lambda (viewer-process _event)
                                (when (or (memq (process-status viewer-process) '(signal failed))
                                          (and (eq (process-status viewer-process) 'exit)
                                               (not (zerop (process-exit-status viewer-process)))))
                                  (message "Could not open attachment with %s" program))))
                             (message "Saved attachment to %s" path)))
                       (error (message "Matrix attachment: %s" (error-message-string problem))))
                   (kill-buffer output)))))
          (error
           (kill-buffer output)
           (signal (car problem) (cdr problem))))
        (message "Downloading Matrix attachment…")))))

(defun matrix-export--write-sync-log (title details)
  (unless (buffer-live-p matrix-export--sync-log)
    (setq matrix-export--sync-log (generate-new-buffer "*Matrix sync log*"))
    (with-current-buffer matrix-export--sync-log
      (special-mode)))
  (with-current-buffer matrix-export--sync-log
    (let ((inhibit-read-only t))
      (erase-buffer)
      (insert (propertize title 'face 'bold) "\n\n" details)
      (goto-char (point-min))
      (set-buffer-modified-p nil))))

(defun matrix-export--sync-notice (title)
  (message "%s (press Ctrl-C + l to view the log)" title))

(defun matrix-export-view-sync-log ()
  "Show the latest Matrix sync log."
  (interactive)
  (let* ((owner (or matrix-export--sync-log-owner (current-buffer)))
         (log (when (buffer-live-p owner)
                (buffer-local-value 'matrix-export--sync-log owner))))
    (unless (buffer-live-p log)
      (user-error "No Matrix sync log yet"))
    (pop-to-buffer-same-window log)))

(defun matrix-export-sync ()
  "Sync the archive in the background, then refresh the search."
  (interactive)
  (unless (derived-mode-p 'matrix-export-search-mode)
    (user-error "Open Matrix Export before syncing"))
  (unless (and matrix-export--sync-process (process-live-p matrix-export--sync-process))
    (let ((results (current-buffer))
          (output (generate-new-buffer " *matrix-export sync output*")))
      (condition-case problem
          (setq matrix-export--sync-process
                (make-process
                 :name "matrix-export sync"
                 :command (append matrix-export--command '("sync" "--non-interactive")
                                  (when matrix-export-homeserver
                                    (list "--homeserver" matrix-export-homeserver)))
                 :buffer output
                 :connection-type 'pipe
                 :coding 'utf-8-unix
                 :noquery t
                 :sentinel
                 (lambda (process _event)
                   (when (memq (process-status process) '(exit signal failed))
                     (unwind-protect
                         (when (buffer-live-p results)
                           (with-current-buffer results
                             (when (eq matrix-export--sync-process process)
                               (setq matrix-export--sync-process nil)
                               (matrix-export--finish-sync process output))))
                       (kill-buffer output))))))
        (error
         (kill-buffer output)
         (let ((title "Matrix sync could not start"))
           (matrix-export--write-sync-log title (error-message-string problem))
           (matrix-export--sync-notice title)))))
    (force-mode-line-update)))

(defun matrix-export--finish-sync (process output)
  (let* ((status (process-exit-status process))
         (exited (eq (process-status process) 'exit))
         (success (and exited (= status 0)))
         (partial (and exited (= status 2)))
         (title (cond (success "Matrix sync finished")
                      (partial "Matrix sync finished with incomplete results")
                      (exited (format "Matrix sync failed (status %d)" status))
                      (t (format "Matrix sync was interrupted (signal %d)" status)))))
    (matrix-export--write-sync-log title (with-current-buffer output (buffer-string)))
    (unless success
      (matrix-export--sync-notice title))
    (when (or success partial)
      (condition-case problem
          (matrix-export-refresh)
        (error (message "Matrix refresh failed: %s" (error-message-string problem)))))
    (force-mode-line-update)))

(defvar matrix-export-search-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map tabulated-list-mode-map)
    (define-key map (kbd "s") #'matrix-export-search)
    (define-key map (kbd "RET") #'matrix-export-open-message)
    (define-key map (kbd "<return>") #'matrix-export-open-message)
    map))

(define-key matrix-export-search-mode-map (kbd "q") #'matrix-export--quit-search)
(define-key matrix-export-search-mode-map (kbd "t") #'matrix-export-toggle-threads)
(define-key matrix-export-search-mode-map (kbd "TAB") #'matrix-export-toggle-thread)
(define-key matrix-export-search-mode-map (kbd "<tab>") #'matrix-export-toggle-thread)
(define-key matrix-export-search-mode-map (kbd "g") #'matrix-export-sync)
(define-key matrix-export-search-mode-map (kbd "r") #'matrix-export-mark-read)
(define-key matrix-export-search-mode-map (kbd "n") #'matrix-export-expand-room-context)
(define-key matrix-export-search-mode-map (kbd "f") #'matrix-export-show-room)
(define-key matrix-export-search-mode-map (kbd "v") #'matrix-export-view-attachment)
(define-key matrix-export-search-mode-map (kbd "o") #'matrix-export-open-in-element)
(define-key matrix-export-search-mode-map (kbd "C-c l") #'matrix-export-view-sync-log)

(define-derived-mode matrix-export-search-mode tabulated-list-mode "Matrix Search"
  "Browse and search Matrix messages and thread roots."
  (setq tabulated-list-format
        [("When" 17 nil) ("From" 18 nil) ("Space/Room" 30 nil) ("Thread" 0 nil)]
        tabulated-list-padding 0
        matrix-export--view (make-matrix-export--view))
  (add-hook 'kill-buffer-hook #'matrix-export--cancel nil t)
  (add-hook 'kill-buffer-hook #'matrix-export--kill-preview nil t)
  (matrix-export--track-selection)
  (tabulated-list-init-header))

(defvar matrix-export-message-mode-map
  (let ((map (make-sparse-keymap)))
    (set-keymap-parent map special-mode-map)
    (define-key map (kbd "q") #'matrix-export--quit)
    map))

(define-key matrix-export-message-mode-map (kbd "C-c l") #'matrix-export-view-sync-log)
(define-key matrix-export-message-mode-map (kbd "o") #'matrix-export-open-in-element)
(define-key matrix-export-message-mode-map (kbd "v") #'matrix-export-view-attachment)

(define-derived-mode matrix-export-message-mode special-mode "Matrix Message"
  "Read an archived Matrix message."
  (visual-line-mode 1)
  (setq mode-line-process '(:eval matrix-export--status))
  (add-hook 'kill-buffer-hook #'matrix-export--cancel nil t)
  (add-hook 'kill-buffer-hook #'matrix-export--delete-message-pane nil t))

;;;###autoload
(defun matrix-export ()
  "Open the local Matrix archive, newest messages first."
  (interactive)
  (let ((directory default-directory)
        (command (matrix-export--cli)))
    (switch-to-buffer (generate-new-buffer "*Matrix Search*"))
    (matrix-export-search-mode)
    (setq default-directory directory
          matrix-export--command command)
    (matrix-export-refresh)))

(provide 'matrix-export)
;;; matrix-export.el ends here
